# Record Filtering, Transformation, and Multi-Table Splitting

All six file-format ingestion pipelines support pluggable file pre-processing, record-level filtering, single-table row transformation, multi-table splitting, and `pyarrow.Schema` overrides through `--preprocessors-module` (`CDL_PREPROCESSORS_MODULE`), `--transforms-module` (`CDL_TRANSFORMS_MODULE`), and `--output-schemas-module` (`CDL_OUTPUT_SCHEMAS_MODULE`) defined in [`src/cdm_data_loaders/core/transforms/settings_mixin.py`](https://github.com/kbase/cdm-data-loaders/blob/develop/src/cdm_data_loaders/core/transforms/settings_mixin.py) and [`src/cdm_data_loaders/core/registry.py`](https://github.com/kbase/cdm-data-loaders/blob/develop/src/cdm_data_loaders/core/registry.py):

| Pipeline                                                                                                                                     | CLI Entry Point        | Default Output Format                            | Source of Input `table_name`                                                                                                                                    |
| -------------------------------------------------------------------------------------------------------------------------------------------- | ---------------------- | ------------------------------------------------ | --------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| [`jsonlines/extract.py`](https://github.com/kbase/cdm-data-loaders/blob/develop/src/cdm_data_loaders/pipelines/jsonlines/extract.py)         | `jsonlines_extract`    | `list[dict]` (`pyarrow.Table` if schema map set) | `--table-name` (`settings.table_name`)                                                                                                                          |
| [`jsonlines/jsonschema.py`](https://github.com/kbase/cdm-data-loaders/blob/develop/src/cdm_data_loaders/pipelines/jsonlines/jsonschema.py)   | `jsonlines_jsonschema` | `pyarrow.Table`                                  | Keys of `ENTITY_SCHEMAS` (or preset entrypoint `ncbi_datasets`)                                                                                                 |
| [`jsonlines/pydantic.py`](https://github.com/kbase/cdm-data-loaders/blob/develop/src/cdm_data_loaders/pipelines/jsonlines/pydantic.py)       | `jsonlines_pydantic`   | `pyarrow.Table`                                  | Keys of `ENTITY_MODELS`                                                                                                                                         |
| [`xsv/pipeline.py`](https://github.com/kbase/cdm-data-loaders/blob/develop/src/cdm_data_loaders/pipelines/xsv/pipeline.py)                   | `xsv`                  | `pyarrow.Table`                                  | `--table-name` or keys of `ENTITY_SCHEMAS` (or preset entrypoints `uniprot_idmapping`, `gtdb`, `gtdb_release`)                                                    |
| [`xmltodict/pipeline.py`](https://github.com/kbase/cdm-data-loaders/blob/develop/src/cdm_data_loaders/pipelines/xmltodict/pipeline.py)       | `xmltodict`            | `list[dict]` (`pyarrow.Table` if schema map set) | `--table-name` (`settings.table_name`)                                                                                                                          |
| [`xmltopyarrow/pipeline.py`](https://github.com/kbase/cdm-data-loaders/blob/develop/src/cdm_data_loaders/pipelines/xmltopyarrow/pipeline.py) | `xmltopyarrow`         | `pyarrow.Table`                                  | `--table-name` (or preset entrypoints `pubmed`, `uniprot`, `uniref50`, `uniref90`, `uniref100`, `uniprot_cdm`, `uniref50_cdm`, `uniref90_cdm`, `uniref100_cdm`) |

---

## Processing Lifecycle

File pre-processors run **before** a file is opened and parsed. Record transforms run **after** a record is parsed and validated against its input schema or model, and **before** rows are buffered into pages by `DictBuffer` ([`src/cdm_data_loaders/core/buffer.py`](https://github.com/kbase/cdm-data-loaders/blob/develop/src/cdm_data_loaders/core/buffer.py)):

**Pre-process File (`FilePreprocessFn`)**:

  - Each `FileItemDict` yielded by `dlt.sources.filesystem` passes through any `FilePreprocessFn` functions registered in `FILE_PREPROCESSORS`.
  - Returning `None` skips the file without error.
  - Raising `FilePreprocessError` routes a diagnostic row to `_rejected` (with `source_file` and `error_detail`), logs an error, skips the file, and records the failure in `report.txt` (`load_errors`).

**Parse and Validate**:

  - Malformed lines or records that fail input validation (`JSON Schema`, `Pydantic`, or `qsv`) are routed directly to `_rejected` (with `table_name` set to the input table name) without calling the transform function.

**Transform and Route (`TableTransformFn`)**:

  - Each valid record (`dict[str, Any]`) or Arrow batch (`pyarrow.Table`) passes through the `TableTransformFn` (or composed tuple of `TableTransformFn` steps) registered in `TABLE_TRANSFORMS` for the input `table_name`.
  - A transform can accept an optional second `TransformContext` parameter (`table_name`, `source_file`, `file_name`).
  - The transform returns `{destination_table_name: [row_dict, ...]}` or `{destination_table_name: pa.Table}`.
  - Returning `{}` (or empty row lists / zero-row Arrow tables) drops the data.

**Coerce and Buffer (`DictBuffer`)**:

  - When `loader_file_format` is `parquet` or `iceberg` (`settings.use_pyarrow` is `True`), `_rejected` uses `REJECTED_PYARROW_SCHEMA`, and any destination table with an entry in `settings.schema_map` (either derived from the pipeline's input schema or supplied via `OUTPUT_SCHEMAS`) has its rows coerced against that `pyarrow.Schema` and emitted as a `pyarrow.Table` page.
  - When `loader_file_format` is `jsonl` (`settings.use_pyarrow` is `False`), `settings.schema_map` is `None` and all tables (including `_rejected`) are emitted as `list[dict]` pages.
  - When `loader_file_format` is `file_listing`, file pre-processors, parsers, validators, and table transforms are skipped, and the pipeline writes `file_listing.txt` instead (see [Core Pipeline and KBase CTS Execution Guide](core_cts_execution.md)).

---

## Defining Pre-processor, Transform, and Output Schema Modules

Create an importable Python module exporting `FILE_PREPROCESSORS`, `TABLE_TRANSFORMS`, and/or `OUTPUT_SCHEMAS` using the callable types in [`src/cdm_data_loaders/core/registry.py`](https://github.com/kbase/cdm-data-loaders/blob/develop/src/cdm_data_loaders/core/registry.py) and [`src/cdm_data_loaders/core/preprocessors.py`](https://github.com/kbase/cdm-data-loaders/blob/develop/src/cdm_data_loaders/core/preprocessors.py):

**`FILE_PREPROCESSORS`** (`--preprocessors-module` / `CDL_PREPROCESSORS_MODULE`):

  - Accepts either a pipeline-wide sequence `Sequence[FilePreprocessFn]` or a per-table mapping `dict[str, Sequence[FilePreprocessFn] | FilePreprocessFn]`.
  - Each `FilePreprocessFn` has signature `(file_item: FileItemDict) -> FileItemDict | None`.
  - Built-in pre-processor: `validate_md5_sidecar` in [`src/cdm_data_loaders/core/md5_preprocessor.py`](https://github.com/kbase/cdm-data-loaders/blob/develop/src/cdm_data_loaders/core/md5_preprocessor.py) (enabled by default on `pubmed`, and usable via `--preprocessors-module cdm_data_loaders.core.md5_preprocessor`).

**`TABLE_TRANSFORMS`** (`--transforms-module` / `CDL_TRANSFORMS_MODULE`): `dict[str, TableTransformFn | tuple[TableTransformFn, ...]]`

  - Each entry accepts a single `dict[str, Any]` record (`RecordTransformFn`) or a vectorized `pyarrow.Table` batch (`ArrowTableTransformFn`), plus an optional second `TransformContext` parameter (`table_name`, `source_file`, `file_name`):
    - `{}` (or `{"table": []}`) filters out (drops) the record or batch.
    - `{"table": [new_row]}` or `{"table": new_pa_table}` transforms data 1-to-1.
    - `{"table": [row_1, row_2]}` unnests or fans out 1-to-N rows into the same table.
    - `{"parent_table": [parent_row], "child_table": [child_1, child_2]}` splits data across multiple destination tables.
    - `{"_rejected": [rejected_row]}` routes rows to the shared `_rejected` table.
  - Supplying a tuple `(step_1, step_2)` composes two or more transforms in a single pass (such as `(emit_raw_table, transform_fn)` from [`src/cdm_data_loaders/core/transforms/routing.py`](https://github.com/kbase/cdm-data-loaders/blob/develop/src/cdm_data_loaders/core/transforms/routing.py)).
  - When no transform is configured for a table, records are routed unchanged to `{table_name: [record]}` (or `{table_name: batch}`).

**`OUTPUT_SCHEMAS`** (`--output-schemas-module` / `CDL_OUTPUT_SCHEMAS_MODULE`): `dict[str, pa.Schema]`

  - Optional mapping of `{destination_table_name: pyarrow.Schema}` overriding or supplying `pyarrow.Schema` definitions for transformed or split destination tables. Preset settings subclasses can lock built-in transforms and output schemas off the CLI with `LockedTransformHooksMixin` ([`src/cdm_data_loaders/core/transforms/settings_mixin.py`](https://github.com/kbase/cdm-data-loaders/blob/develop/src/cdm_data_loaders/core/transforms/settings_mixin.py)) and attach table descriptions via `with_schema_description` ([`src/cdm_data_loaders/utils/arrow_schema.py`](https://github.com/kbase/cdm-data-loaders/blob/develop/src/cdm_data_loaders/utils/arrow_schema.py)).

---

## Validating or Skipping Files Before Parsing (`FILE_PREPROCESSORS`)

Combine the built-in `validate_md5_sidecar` pre-processor with a custom `FilePreprocessFn` that skips zero-byte placeholder files and rejects files exceeding a size threshold:

```python
from typing import Final

from dlt.common.storages.fsspec_filesystem import FileItemDict

from cdm_data_loaders.core.file_items import source_id
from cdm_data_loaders.core.md5_preprocessor import validate_md5_sidecar
from cdm_data_loaders.core.preprocessors import FilePreprocessError
from cdm_data_loaders.core.registry import FilePreprocessFn

MAX_RAW_BYTES: Final[int] = 10 * 1024 * 1024 * 1024


def check_nonempty_and_size(file_item: FileItemDict) -> FileItemDict | None:
    """Skip empty files and reject files larger than MAX_RAW_BYTES.

    :param file_item: Discovered input file item.
    :type file_item: FileItemDict
    :return: Validated file item, or ``None`` when the file is empty.
    :rtype: FileItemDict | None
    """
    size_in_bytes = int(file_item.get("size_in_bytes") or 0)
    if size_in_bytes == 0:
        return None
    if size_in_bytes > MAX_RAW_BYTES:
        msg = f"File {source_id(file_item)} exceeds {MAX_RAW_BYTES} bytes ({size_in_bytes})"
        raise FilePreprocessError(msg)
    return file_item


FILE_PREPROCESSORS: Final[tuple[FilePreprocessFn, ...]] = (
    check_nonempty_and_size,
    validate_md5_sidecar,
)
```

#### CLI Invocation

```sh
DESTINATION__LOCAL_FS__DESTINATION_TYPE=filesystem \
uv run jsonlines_extract \
  --input-dir ./input \
  --output-dir ./output \
  --dataset-name raw_events \
  --table-name events \
  --file-glob "*.jsonl.gz" \
  --preprocessors-module my_package.file_checks \
  --use-destination local_fs
```

---

## Filtering Out Data

### Use Case: Dropping Empty NCBI Annotation Reports (`total_count == 0`)

NCBI Datasets API annotation report JSONL files contain summary lines where no annotations were found:

```json
{"reports": [{"annotation": {"gene_id": 1001, "name": "dnaA", "symbol": "dnaA"}}], "total_count": 1}
{"reports": [], "total_count": 0}
```

Both lines are valid against [`annotationReport.schema.json`](https://github.com/kbase/cdm-data-loaders/blob/develop/src/cdm_data_loaders/schemas/ncbi_datasets/annotationReport.schema.json), so `jsonlines_jsonschema` accepts both during validation. To drop records with `total_count == 0` instead of writing empty rows to the `annotation_report` table:

```python
import json
from importlib.resources import files
from typing import Any, Final

from cdm_data_loaders.core.registry import RecordTransformFn

ANNOTATION_REPORT_SCHEMA: Final[dict[str, Any]] = json.loads(
    files("cdm_data_loaders.schemas.ncbi_datasets").joinpath("annotationReport.schema.json").read_text(encoding="utf-8")
)

# entity schemas and table transforms can live in the same module or separate modules
ENTITY_SCHEMAS: Final[dict[str, dict[str, Any]]] = {
    "annotation_report": ANNOTATION_REPORT_SCHEMA,
}


def filter_nonzero_annotation_reports(
    record: dict[str, Any],
) -> dict[str, list[dict[str, Any]]]:
    """Drop annotation report responses with total_count == 0.

    :param record: Validated annotation report record.
    :type record: dict[str, Any]
    :return: Destination table row mapping.
    :rtype: dict[str, list[dict[str, Any]]]
    """
    if record.get("total_count", 0) == 0:
        return {}
    return {"annotation_report": [record]}


TABLE_TRANSFORMS: Final[dict[str, RecordTransformFn]] = {
    "annotation_report": filter_nonzero_annotation_reports,
}
```

#### CLI Invocation

```sh
DESTINATION__LOCAL_FS__DESTINATION_TYPE=filesystem \
uv run jsonlines_jsonschema \
  --entity-schemas my_package.ncbi_transforms \
  --transforms-module my_package.ncbi_transforms \
  --input-dir ./input \
  --output-dir ./output \
  --dataset-name ncbi_annotations \
  --use-destination local_fs \
  --use-output-dir-for-pipeline-metadata true \
  --loader-file-format parquet
```

---

## Data Transformation Within a Single Table Row

### Transforming Fields in a Single Table (`xsv` or `jsonlines_extract`)

Suppose an XSV or JSONL pipeline ingests genome quality rows into table `genome_metrics` and you want to:

- filter out low-completeness rows (`completeness < 50.0`),
- normalize the `accession` prefix, and
- compute a derived `quality_score = completeness - (5.0 * contamination)` field within the row.

```python
from typing import Any, Final

from cdm_data_loaders.core.registry import RecordTransformFn


def transform_genome_metrics(
    record: dict[str, Any],
) -> dict[str, list[dict[str, Any]]]:
    """Filter low-completeness rows and add a derived quality_score column.

    :param record: Validated genome metrics row.
    :type record: dict[str, Any]
    :return: Destination table row mapping.
    :rtype: dict[str, list[dict[str, Any]]]
    """
    completeness = float(record["completeness"])
    contamination = float(record["contamination"])
    if completeness < 50.0:
        return {}

    transformed = {
        **record,
        "accession": record["accession"].strip().upper(),
        "quality_score": round(completeness - (5.0 * contamination), 2),
    }
    return {"genome_metrics": [transformed]}


TABLE_TRANSFORMS: Final[dict[str, RecordTransformFn]] = {
    "genome_metrics": transform_genome_metrics,
}
```

#### CLI Invocation (`xsv`)

Single-table mode (`--table-name` and `--schema-file`):

```sh
DESTINATION__LOCAL_FS__DESTINATION_TYPE=filesystem \
uv run xsv \
  --input-dir ./input \
  --output-dir ./output \
  --dataset-name checkm2 \
  --table-name genome_metrics \
  --schema-file ./schemas/genome_metrics.schema.json \
  --transforms-module my_package.quality_transforms \
  --use-destination local_fs \
  --loader-file-format parquet
```

Multi-schema mode uses `--entity-schemas` (`ENTITY_SCHEMAS: dict[str, dict]`) with one `<input_dir>/<table_name>/` subdirectory per key:

```sh
DESTINATION__LOCAL_FS__DESTINATION_TYPE=filesystem \
uv run xsv \
  --input-dir ./input \
  --output-dir ./output \
  --dataset-name checkm2 \
  --entity-schemas my_package.xsv_schemas \
  --transforms-module my_package.quality_transforms \
  --use-destination local_fs \
  --loader-file-format parquet
```

### Single-Table Row Transformation with a Custom PyArrow Schema (`OUTPUT_SCHEMAS`)

When a single-table transformation adds, removes, or retypes columns relative to the input schema, supply `OUTPUT_SCHEMAS` via `--output-schemas-module` so `DictBuffer` serializes the transformed structure with the updated `pyarrow.Schema`:

```python
from typing import Any, Final

import pyarrow as pa

from cdm_data_loaders.core.registry import RecordTransformFn

WIDGET_OUTPUT_SCHEMA: Final[pa.Schema] = pa.schema(
    [
        pa.field("widget_id", pa.string()),
        pa.field("count", pa.int64()),
        pa.field("is_bulk", pa.bool_()),
    ]
)


def enrich_widget(record: dict[str, Any]) -> dict[str, list[dict[str, Any]]]:
    """Project fields and add a boolean is_bulk flag.

    :param record: Input widget record.
    :type record: dict[str, Any]
    :return: Destination table row mapping.
    :rtype: dict[str, list[dict[str, Any]]]
    """
    count = int(record["count"])
    return {
        "widget": [
            {
                "widget_id": record["widget_id"],
                "count": count,
                "is_bulk": count >= 100,
            }
        ]
    }


TABLE_TRANSFORMS: Final[dict[str, RecordTransformFn]] = {
    "widget": enrich_widget,
}

OUTPUT_SCHEMAS: Final[dict[str, pa.Schema]] = {
    "widget": WIDGET_OUTPUT_SCHEMA,
}
```

---

## Splitting a Single Record Across Multiple Tables

A single `RecordTransformFn` can decompose one input record into rows for multiple destination tables in one pass.

### Multi-Table Split with `DictBuffer` (`jsonlines_extract`, `jsonlines_pydantic`, `xsv`, `xmltodict`)

Suppose each input record in `assembly_report` contains assembly-level metadata plus a nested `contigs` list:

```json
{
  "assembly_id": "GCF_000005845.2",
  "organism_name": "Escherichia coli str. K-12 substr. MG1655",
  "total_count": 2,
  "contigs": [
    {"contig_id": "NC_000913.3", "length": 4641652, "gc_percent": 50.8},
    {"contig_id": "NZ_CP009273.1", "length": 92721, "gc_percent": 48.2}
  ]
}
```

To split each input record into an `assemblies` parent table and an `assembly_contigs` child table linked by `assembly_id`:

```python
from typing import Any, Final

from cdm_data_loaders.core.registry import RecordTransformFn


def split_assembly_and_contigs(
    record: dict[str, Any],
) -> dict[str, list[dict[str, Any]]]:
    """Filter empty reports and split assembly metadata from per-contig rows.

    :param record: Input assembly report record.
    :type record: dict[str, Any]
    :return: Parent and child destination table rows.
    :rtype: dict[str, list[dict[str, Any]]]
    """
    if record.get("total_count", 0) == 0:
        return {}

    assembly_id = record["assembly_id"]
    assembly_row = {
        "assembly_id": assembly_id,
        "organism_name": record.get("organism_name"),
        "contig_count": len(record.get("contigs", [])),
    }
    contig_rows = [
        {
            "assembly_id": assembly_id,
            "contig_id": contig["contig_id"],
            "length": contig["length"],
            "gc_percent": contig.get("gc_percent"),
        }
        for contig in record.get("contigs", [])
    ]

    return {
        "assemblies": [assembly_row],
        "assembly_contigs": contig_rows,
    }


TABLE_TRANSFORMS: Final[dict[str, RecordTransformFn]] = {
    # keyed by the input table_name ("assembly_report")
    "assembly_report": split_assembly_and_contigs,
}
```

- The key in `TABLE_TRANSFORMS` (`"assembly_report"`) matches the pipeline's input `table_name` (`--table-name assembly_report` or `ENTITY_MODELS["assembly_report"]`).
- Any malformed or invalid input records are still written to `_rejected` with `table_name = "assembly_report"`.
- Valid records are split and written to the `assemblies` and `assembly_contigs` destination tables.
- If a record has `contigs: []`, `"assembly_contigs": []` is ignored so only `"assemblies"` receives a row.

#### CLI Invocation (`jsonlines_extract` or `xmltodict`)

```sh
# with jsonlines_extract
DESTINATION__LOCAL_FS__DESTINATION_TYPE=filesystem \
uv run jsonlines_extract \
  --input-dir ./input \
  --output-dir ./output \
  --dataset-name assemblies_ds \
  --table-name assembly_report \
  --transforms-module my_package.assembly_split_transforms \
  --use-destination local_fs \
  --loader-file-format parquet

# with xmltodict
DESTINATION__LOCAL_FS__DESTINATION_TYPE=filesystem \
uv run xmltodict \
  --input-dir ./input_xml \
  --output-dir ./output \
  --dataset-name assemblies_ds \
  --table-name assembly_report \
  --xml-tag Assembly \
  --transforms-module my_package.assembly_split_transforms \
  --use-destination local_fs \
  --loader-file-format parquet
```

### Multi-Table Split with PyArrow Schemas (`OUTPUT_SCHEMAS`)

When splitting records and supplying explicit Arrow schemas for output tables, provide a `pyarrow.Schema` for every output table in `OUTPUT_SCHEMAS`:

```python
from typing import Final

import pyarrow as pa

from cdm_data_loaders.core.registry import RecordTransformFn
from my_package.assembly_split_transforms import split_assembly_and_contigs

ASSEMBLIES_SCHEMA: Final[pa.Schema] = pa.schema(
    [
        pa.field("assembly_id", pa.string()),
        pa.field("organism_name", pa.string()),
        pa.field("contig_count", pa.int64()),
    ]
)

ASSEMBLY_CONTIGS_SCHEMA: Final[pa.Schema] = pa.schema(
    [
        pa.field("assembly_id", pa.string()),
        pa.field("contig_id", pa.string()),
        pa.field("length", pa.int64()),
        pa.field("gc_percent", pa.float64()),
    ]
)

TABLE_TRANSFORMS: Final[dict[str, RecordTransformFn]] = {
    "assembly_report": split_assembly_and_contigs,
}

OUTPUT_SCHEMAS: Final[dict[str, pa.Schema]] = {
    "assemblies": ASSEMBLIES_SCHEMA,
    "assembly_contigs": ASSEMBLY_CONTIGS_SCHEMA,
}
```

When `OUTPUT_SCHEMAS` is provided:

- Each row returned by `split_assembly_and_contigs` for a table present in `OUTPUT_SCHEMAS` is coerced to its target table's `pyarrow.Schema` via `coerce_json_record_for_pyarrow`.
- `DictBuffer` accumulates rows per output table (`assemblies` and `assembly_contigs`) and flushes `pyarrow.Table` pages independently when a table reaches `--buffer-size`.
- Any output table not present in the resolved schema map is left as uncoerced `dict` rows and emitted by `DictBuffer` as `list[dict]` pages.

---

## Programmatic Usage in Python

Pass `preprocessors_module`, `transforms_module`, and `output_schemas_module` directly when constructing any pipeline settings class in Python:

```python
from pathlib import Path

from cdm_data_loaders.pipelines.jsonlines.jsonschema import (
    run_jsonlines_pipeline,
)
from cdm_data_loaders.pipelines.jsonlines.settings import JsonlJsonschemaIngestSettings

settings = JsonlJsonschemaIngestSettings(
    input_dir=Path("./input"),
    output_dir=Path("./output"),
    dataset_name="ncbi_annotations",
    entity_schemas="my_package.ncbi_transforms",
    transforms_module="my_package.ncbi_transforms",
    use_destination="local_fs",
    use_output_dir_for_pipeline_metadata=True,
    loader_file_format="parquet",
)

load_info = run_jsonlines_pipeline(settings)
```

---

## Vectorized PyArrow Table Transforms and Raw Table Emission (`emit_raw_table` and `TransformContext`)

When ingesting large tabular files via `xsv` (or a preset XSV pipeline such as `uniprot_idmapping`), annotating a transform's first parameter as `pyarrow.Table` keeps the entire batch vectorized in Arrow without materializing per-row Python dicts. Composing `emit_raw_table` with a specialised Arrow transform in `TABLE_TRANSFORMS` emits both `raw_<table_name>` and the standardised destination table in a single pass (as implemented in [`datasets/uniprot/idmapping.py`](https://github.com/kbase/cdm-data-loaders/blob/develop/src/cdm_data_loaders/datasets/uniprot/idmapping.py)):

```python
import pyarrow as pa
import pyarrow.compute as pc

from cdm_data_loaders.core.registry import TableTransformFn, TransformContext
from cdm_data_loaders.core.transforms.routing import emit_raw_table
from cdm_data_loaders.utils.arrow_schema import with_schema_description

RAW_ID_MAPPING_SCHEMA = with_schema_description(
    pa.schema(
        [
            pa.field("uniprot_id", pa.string(), nullable=False),
            pa.field("db_reference_type", pa.string(), nullable=False),
            pa.field("db_reference_id", pa.string(), nullable=False),
        ]
    ),
    "raw ID mapping data from UniProt",
)

ID_MAPPING_SCHEMA = with_schema_description(
    pa.schema(
        [
            pa.field("uniprot_id", pa.string(), nullable=False),
            pa.field("db_reference", pa.string(), nullable=False),
            pa.field("source", pa.string(), nullable=False),
        ]
    ),
    "Standardised mapping data from UniProt",
)


def transform_id_mapping(table: pa.Table, ctx: TransformContext) -> dict[str, pa.Table]:
    """Build CURIE-prefixed identifiers and attach the input file basename."""
    if table.num_rows == 0:
        return {}
    uniprot_col = pc.binary_join_element_wise("uniprot:", table.column("uniprot_id"), "")
    db_ref_col = pc.binary_join_element_wise(
        table.column("db_reference_type"),
        table.column("db_reference_id"),
        ":",
    )
    source_col = pa.repeat(pa.scalar(ctx.file_name or "", type=pa.string()), table.num_rows)
    return {
        "id_mapping": pa.Table.from_arrays(
            [uniprot_col, db_ref_col, source_col],
            schema=ID_MAPPING_SCHEMA,
        )
    }


TABLE_TRANSFORMS: dict[str, tuple[TableTransformFn, ...]] = {
    "id_mapping": (emit_raw_table, transform_id_mapping),
}

OUTPUT_SCHEMAS: dict[str, pa.Schema] = {
    "raw_id_mapping": RAW_ID_MAPPING_SCHEMA,
    "id_mapping": ID_MAPPING_SCHEMA,
}
```

### PyArrow Transform Behavior Specification

The [PyArrow Table Transform Specification](pyarrow_transforms_specification.md) is the executable reference for supported input types, nested paths, output schemas, metadata, chunking, and failure behavior. The sections below focus on usage examples.

### Targeting Nested Struct, List, and Map Fields (`FieldPath`)

All helpers in [`src/cdm_data_loaders/core/transforms/pyarrow_transforms.py`](https://github.com/kbase/cdm-data-loaders/blob/develop/src/cdm_data_loaders/core/transforms/pyarrow_transforms.py) accept `column_name` as a `FieldPath` (`str | Sequence[str]`):

- A single string (such as `"col.with.dots"`) or a 1-element sequence (`("col.with.dots",)`) selects a top-level column literally without splitting on dots.
- A multi-element sequence starts at root column `column_name[0]` and walks nested Arrow containers:
  - List containers (`list`, `large_list`, `fixed_size_list`, `list_view`, `large_list_view`) unwrap automatically at intermediate steps without consuming a path segment.
  - Struct containers (`pa.struct`) select the named child field.
  - Map containers (`pa.map_`) select the map key or item field by name (`"key"` and `"value"` by default; transforming map keys sets `keys_sorted=False`).
- `prefix_column`, `preferred_prefix`, `regex_replace`, `regex_parse`, `iso_date`, `to_boolean`, and `null_sentinel` also unwrap list layers at the target leaf, whereas `split_column_to_list` requires a scalar UTF-8 string leaf.
- Leaving `output_column=None` overwrites the target column or nested struct or map field in place. Setting `output_column` (directly on `iso_date` and `split_column_to_list`, or via `options=...(output_column=...)` on the other transforms) on a multi-step path requires the immediate parent of the final segment to be a `pa.StructType` and appends the output field as a sibling inside that struct.

You can chain nested helpers across parsed `list<struct>` columns, as used in [`src/cdm_data_loaders/datasets/gtdb/hooks.py`](https://github.com/kbase/cdm-data-loaders/blob/develop/src/cdm_data_loaders/datasets/gtdb/hooks.py):

```python
import pyarrow as pa

from cdm_data_loaders.core.transforms.pyarrow_transforms import (
    preferred_prefix,
    regex_parse,
    regex_replace,
    split_column_to_list,
)

TAXON_ITEM_SCHEMA = pa.schema(
    [
        pa.field("name", pa.string()),
        pa.field("percent", pa.float64()),
    ]
)

table = pa.table(
    {
        "hits": pa.array(
            [[{"raw_taxa": "g__Nitrososphaera 91.07%, g__TA-21 1.79%", "rank": "genus"}], None],
            type=pa.list_(pa.struct([pa.field("raw_taxa", pa.string()), pa.field("rank", pa.string())])),
        ),
    }
)

table = split_column_to_list(table, ("hits", "raw_taxa"), ", ", output_column="parsed_taxa")
table = regex_parse(
    table,
    ("hits", "parsed_taxa"),
    r"^([a-z]__.+) (\d+\.\d+)%$",
    TAXON_ITEM_SCHEMA,
)
table = regex_replace(table, ("hits", "parsed_taxa", "name"), r"^[a-z]__", "")
table = preferred_prefix(table, ("hits", "parsed_taxa", "name"), "gtdb")
```

### Prefixing PyArrow Columns with a String (`prefix_column`)

Use `prefix_column` from [`src/cdm_data_loaders/core/transforms/pyarrow_transforms.py`](https://github.com/kbase/cdm-data-loaders/blob/develop/src/cdm_data_loaders/core/transforms/pyarrow_transforms.py) to prepend a string to non-null values in string (`string`, `large_string`, `string_view`) or nested list columns. Nulls remain null and empty strings become the prefix. Pass a nested field path to target fields inside `struct`, `map`, or `list<struct>` columns. Pass `options=PrefixOptions(output_column=...)` to append a new top-level column or sibling struct field instead of overwriting the source, or override `preserve_empty` and `allow_integer`:

```python
from cdm_data_loaders.core.transforms.pyarrow_transforms import PrefixOptions, prefix_column

table = prefix_column(table, "name", "taxon:")
table = prefix_column(table, "aliases", "taxon:", options=PrefixOptions(output_column="qualified_aliases"))
table = prefix_column(table, ("hits", "name"), "taxon:")
table = prefix_column(table, ("xrefs", "value"), "taxon:")
```

### Applying Bioregistry Preferred Prefixes to PyArrow Columns (`preferred_prefix`)

Use `preferred_prefix` from [`src/cdm_data_loaders/core/transforms/pyarrow_transforms.py`](https://github.com/kbase/cdm-data-loaders/blob/develop/src/cdm_data_loaders/core/transforms/pyarrow_transforms.py) inside vectorized PyArrow table transforms to prepend a Bioregistry preferred prefix (`<preferred_prefix>:`) to string, integer, or nested list columns and return the updated `pyarrow.Table`. Integer values are cast to strings, nulls and empty strings (`""`) remain unchanged, and unregistered prefixes fall back to the input prefix while logging an error. Pass a sequence of nested field names as `column_name` to target fields inside `struct`, `map` (`"key"` / `"value"` or custom field names), `struct<list<...>>`, or `list<struct>` columns, and pass `options=PreferredPrefixOptions(output_column=...)` to append a new top-level column or sibling struct field instead of overwriting the source:

```python
import pyarrow as pa

from cdm_data_loaders.core.transforms.pyarrow_transforms import PreferredPrefixOptions, preferred_prefix

table = pa.table(
    {
        "ncbi_taxid": pa.array([562, None], type=pa.int64()),
        "gtdb_id": pa.array(["GCF_000005845.2", ""], type=pa.string()),
        "pubmed_ids": pa.array([["12345", "67890"], None], type=pa.list_(pa.string())),
        "hits": pa.array(
            [[{"taxon_id": 562, "score": 1.0}], None],
            type=pa.list_(pa.struct([pa.field("taxon_id", pa.int64()), pa.field("score", pa.float64())])),
        ),
        "xrefs": pa.array([[("primary", 562)], None], type=pa.map_(pa.string(), pa.int64())),
    }
)

table = preferred_prefix(table, "ncbi_taxid", "ncbitaxon")
table = preferred_prefix(table, "gtdb_id", "gtdb")
table = preferred_prefix(table, "pubmed_ids", "PMID")
table = preferred_prefix(
    table,
    ("hits", "taxon_id"),
    "ncbitaxon",
    options=PreferredPrefixOptions(output_column="taxon_curie"),
)
table = preferred_prefix(table, ("xrefs", "value"), "ncbitaxon")
```

### Replacing Substrings with Regular Expressions (`regex_replace`)

Use `regex_replace` from [`src/cdm_data_loaders/core/transforms/pyarrow_transforms.py`](https://github.com/kbase/cdm-data-loaders/blob/develop/src/cdm_data_loaders/core/transforms/pyarrow_transforms.py) inside vectorized PyArrow table transforms to rewrite matches of an RE2 pattern in string (`string`, `large_string`, `string_view`) or nested list columns and return the updated `pyarrow.Table`. Null values remain null, capture-group backreferences in `replacement` use RE2 `\1`, `\2`, ... syntax, `max_replacements` caps replacements per element from the left, `column_name` accepts nested field paths into `struct`, `map`, or `list<struct>` columns (such as `regex_parse` output), and `options=RegexReplaceOptions(output_column=...)` appends a new top-level column or sibling struct field instead of overwriting the source:

```python
import pyarrow as pa

from cdm_data_loaders.core.transforms.pyarrow_transforms import RegexReplaceOptions, regex_replace

table = pa.table(
    {
        "accession": pa.array(["GB_GCA_000001405.15", None], type=pa.string()),
        "lineage": pa.array([["d__Bacteria", "p__Bacillota"], None], type=pa.list_(pa.string())),
        "parsed_taxa": pa.array(
            [[{"taxon": "s__Escherichia coli", "percent": 100.0}], None],
            type=pa.list_(pa.struct([pa.field("taxon", pa.string()), pa.field("percent", pa.float64())])),
        ),
        "xrefs": pa.array([[("rep", "RS_GCF_000005845.2")], None], type=pa.map_(pa.string(), pa.string())),
    }
)

table = regex_replace(table, "accession", r"^(GB|RS)_(GC[AF]_)", r"ncbi.assembly:\2")
table = regex_replace(table, "ncbi_taxonomy", r"^[a-z]__", "")
table = regex_replace(
    table,
    ("parsed_taxa", "taxon"),
    r"^[a-z]__",
    "",
    options=RegexReplaceOptions(max_replacements=1, output_column="clean_taxon"),
)
table = regex_replace(table, ("xrefs", "value"), r"^(GB|RS)_", "")
```

### Converting ISO Date Strings to PyArrow Dates (`iso_date`)

Use `iso_date` from [`src/cdm_data_loaders/core/transforms/pyarrow_transforms.py`](https://github.com/kbase/cdm-data-loaders/blob/develop/src/cdm_data_loaders/core/transforms/pyarrow_transforms.py) inside vectorized PyArrow table transforms to convert strings in strict `YYYY-MM-DD` form to `pyarrow.date32()` values. Nulls remain null, malformed strings and invalid calendar dates raise `pyarrow.ArrowInvalid`, and `column_name` accepts nested field paths into `struct`, `map`, or `list<struct>` columns. Pass `output_column` to append a new top-level column or sibling struct field instead of overwriting the source:

```python
from datetime import date

import pyarrow as pa

from cdm_data_loaders.core.transforms.pyarrow_transforms import iso_date

table = pa.table(
    {
        "release_date": pa.array(["2026-11-30", None], type=pa.string()),
        "submission_dates": pa.array([["2024-02-29", "2026-12-01"], None], type=pa.list_(pa.string())),
    }
)

table = iso_date(table, "release_date")
table = iso_date(table, "submission_dates", output_column="parsed_submission_dates")
assert table.to_pydict() == {
    "release_date": [date(2026, 11, 30), None],
    "submission_dates": [["2024-02-29", "2026-12-01"], None],
    "parsed_submission_dates": [[date(2024, 2, 29), date(2026, 12, 1)], None],
}
```

### Converting String Columns to PyArrow Booleans (`to_boolean`)

Use `to_boolean` from [`src/cdm_data_loaders/core/transforms/pyarrow_transforms.py`](https://github.com/kbase/cdm-data-loaders/blob/develop/src/cdm_data_loaders/core/transforms/pyarrow_transforms.py) inside vectorized PyArrow table transforms to convert string tokens to `pyarrow.bool_()` values. Matching is case-insensitive and trims surrounding whitespace. Nulls and empty-after-trim strings remain null, and any other unrecognized value raises `pyarrow.ArrowInvalid`. By default the tokens `true`, `t`, `yes`, `y`, and `1` map to `True` and `false`, `f`, `no`, `n`, and `0` map to `False`; pass a `ToBooleanOptions` instance with `true` and `false` to override these token sets with the representations used in the source file. `column_name` accepts nested field paths into `struct`, `map`, or `list<struct>` columns, and `options=ToBooleanOptions(output_column=...)` appends a new top-level column or sibling struct field instead of overwriting the source:

```python
import pyarrow as pa

from cdm_data_loaders.core.transforms.pyarrow_transforms import ToBooleanOptions, to_boolean

table = pa.table(
    {
        "is_complete": pa.array(["Yes", "no", None], type=pa.string()),
        "is_ref": pa.array(["reference", "other", None], type=pa.string()),
    }
)

table = to_boolean(table, "is_complete")
table = to_boolean(
    table,
    "is_ref",
    options=ToBooleanOptions(true=["reference"], false=["other"], output_column="is_reference"),
)
assert table.to_pydict() == {
    "is_complete": [True, False, None],
    "is_ref": ["reference", "other", None],
    "is_reference": [True, False, None],
}
```

### Replacing NULL Sentinel Strings with PyArrow Nulls (`null_sentinel`)

Use `null_sentinel` from [`src/cdm_data_loaders/core/transforms/pyarrow_transforms.py`](https://github.com/kbase/cdm-data-loaders/blob/develop/src/cdm_data_loaders/core/transforms/pyarrow_transforms.py) inside vectorized PyArrow table transforms to replace NULL sentinel strings with `pyarrow` nulls. By default the case-insensitive tokens `null`, `none`, `n/a`, `na`, `nan`, `nil`, `-`, and the empty string map to null after trimming surrounding whitespace; pass a `NullSentinelOptions` instance with `sentinels` to override this token set with the representations used in the source file, `case_sensitive=True` for exact-case matching, or `strip=False` to disable whitespace trimming. Existing nulls remain null and all other values pass through unchanged. The target column or nested field must be marked nullable in the table schema, otherwise `ValueError` is raised before any data is transformed. `column_name` accepts nested field paths into `struct`, `map`, or `list<struct>` columns, and `options=NullSentinelOptions(output_column=...)` appends a new top-level column or sibling struct field instead of overwriting the source:

```python
import pyarrow as pa

from cdm_data_loaders.core.transforms.pyarrow_transforms import NullSentinelOptions, null_sentinel

table = pa.table(
    {
        "strain": pa.array(["ABC", "N/A", None, "none"], type=pa.string()),
        "score": pa.array(["1.5", "missing", "Missing"], type=pa.string()),
    }
)

table = null_sentinel(table, "strain")
table = null_sentinel(
    table,
    "score",
    options=NullSentinelOptions(sentinels=["missing"], case_sensitive=True, output_column="clean_score"),
)
assert table.to_pydict() == {
    "strain": ["ABC", None, None, None],
    "score": ["1.5", "missing", "Missing"],
    "clean_score": ["1.5", None, "Missing"],
}
```

### Splitting Delimited String Columns into List Columns (`split_column_to_list`)

For Arrow-based table transforms in `xsv` pipelines, `split_column_to_list` in [`src/cdm_data_loaders/core/transforms/pyarrow_transforms.py`](https://github.com/kbase/cdm-data-loaders/blob/develop/src/cdm_data_loaders/core/transforms/pyarrow_transforms.py) splits a UTF-8 string column on a literal delimiter and replaces it with a list column. Supply `output_column` to append a new column instead. Empty and whitespace-only split items are removed from the output lists. Pass a sequence of path segments to `column_name` to split a string field inside a nested `struct`, `list<struct>`, or `map` value struct; `output_column` appends the list as a sibling field inside that struct:

```python
from typing import Final

import pyarrow as pa

from cdm_data_loaders.core.registry import ArrowTableTransformFn, TransformContext
from cdm_data_loaders.core.transforms.pyarrow_transforms import split_column_to_list

GTDB_METADATA_OUTPUT_SCHEMA: Final[pa.Schema] = pa.schema(
    [
        pa.field("accession", pa.string(), nullable=False),
        pa.field("gtdb_taxonomy", pa.string(), nullable=False),
        pa.field("gtdb_taxonomy", pa.list_(pa.string()), nullable=False),
    ]
)


def transform_gtdb_metadata(table: pa.Table, ctx: TransformContext) -> dict[str, pa.Table]:
    """Convert ``gtdb_taxonomy`` to a list by splitting on ``";"``."""
    del ctx
    if table.num_rows == 0:
        return {}
    return {"gtdb_metadata": split_column_to_list(table, "gtdb_taxonomy", ";")}


TABLE_TRANSFORMS: Final[dict[str, ArrowTableTransformFn]] = {
    "gtdb_metadata": transform_gtdb_metadata,
}

OUTPUT_SCHEMAS: Final[dict[str, pa.Schema]] = {
    "gtdb_metadata": GTDB_METADATA_OUTPUT_SCHEMA,
}

nested_table = pa.table(
    {
        "hits": pa.array(
            [[{"lineage": "d__Bacteria;p__Bacillota", "score": 1.0}], None],
            type=pa.list_(pa.struct([pa.field("lineage", pa.string()), pa.field("score", pa.float64())])),
        ),
        "by_id": pa.array(
            [[("k1", {"lineage": "d__Bacteria;p__Bacillota"})], None],
            type=pa.map_(pa.string(), pa.struct([pa.field("lineage", pa.string())])),
        ),
    }
)
nested_with_lists = split_column_to_list(nested_table, ("hits", "lineage"), ";", output_column="taxa")
nested_with_lists = split_column_to_list(nested_with_lists, ("by_id", "value", "lineage"), ";")
```

### Parsing Capture Groups into Typed Structs (`regex_parse`)

Use `regex_parse` from [`src/cdm_data_loaders/core/transforms/pyarrow_transforms.py`](https://github.com/kbase/cdm-data-loaders/blob/develop/src/cdm_data_loaders/core/transforms/pyarrow_transforms.py) to parse scalar strings or every item in string lists into `struct` values. `output_mapping` routes RE2 capture groups to schema fields with replacement strings such as `\1` and `\2`; when omitted, groups map to fields in schema order. Values are cast to the schema field types. Null inputs remain null, while regex mismatches and cast failures log errors and emit null structs. List container types, nulls, and empty lists are preserved:

```python
import pyarrow as pa

from cdm_data_loaders.core.transforms.pyarrow_transforms import RegexParseOptions, regex_parse, split_column_to_list

schema = pa.schema([pa.field("taxon", pa.string()), pa.field("percent", pa.float64())])
table = pa.table({"taxa": pa.array(["g__Nitrososphaera 91.07%, g__TA-21 1.79%", None])})
table = split_column_to_list(table, "taxa", ", ")
table = regex_parse(
    table,
    "taxa",
    r"^[a-z]__(.+) (\d+\.\d+)%$",
    schema,
    options=RegexParseOptions(output_mapping={"taxon": r"\1", "percent": r"\2"}),
)
assert table.column("taxa").to_pylist() == [
    [{"taxon": "Nitrososphaera", "percent": 91.07}, {"taxon": "TA-21", "percent": 1.79}],
    None,
]
```
