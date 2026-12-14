"""Three-stage column-level transform tests for ``gtdb_vs_ncbi`` and ``ncbi_vs_gtdb`` using ``all_ranks.*`` fixtures."""

import shutil
from dataclasses import dataclass
from pathlib import Path
from typing import Final

import pyarrow as pa
import pytest
from _pytest.mark.structures import ParameterSet

from cdm_data_loaders.core.registry import ArrowTableTransformFn, TransformContext
from cdm_data_loaders.core.xsv_staging import XsvWorkPaths, stage_and_validate_local_xsv
from cdm_data_loaders.datasets.gtdb.hooks import (
    ENTITY_SCHEMAS,
    OUTPUT_SCHEMAS,
    transform_gtdb_vs_ncbi,
    transform_ncbi_vs_gtdb,
)
from cdm_data_loaders.schemas.gtdb.schema import (
    GTDB_VS_NCBI_SCHEMA,
    GTDB_VS_NCBI_TABLE,
    NCBI_VS_GTDB_SCHEMA,
    NCBI_VS_GTDB_TABLE,
)
from cdm_data_loaders.validation.jsonschema.models import ValidatedXsvSchema
from tests.helpers.paths_and_constants import TEST_DATA_DIR
from tests.helpers.pyarrow_spec import load_json_records
from tests.helpers.transform_cases import (
    RowTransformCase,
    TransformCaseSuite,
    assert_row_stage_case,
    load_transform_case_suite,
    read_csv_string_rows,
    read_raw_xsv_rows,
    read_validated_csv_slice_table,
    serialize_table_rows,
)


@dataclass(frozen=True, slots=True)
class XVsYTableConfig:
    """Configuration binding a GTDB/NCBI comparison table to its schemas, transform, and case suite."""

    table_name: str
    schema: pa.Schema
    output_schema: pa.Schema
    transform_fn: ArrowTableTransformFn
    list_col: str
    count_col: str
    suite: TransformCaseSuite

    def load_validated_schema(self) -> ValidatedXsvSchema:
        """Load the validated XSV JSON Schema for this comparison table inside test isolation.

        :return ValidatedXsvSchema: validated XSV JSON Schema for ``self.table_name``
        """
        return ValidatedXsvSchema.from_file(ENTITY_SCHEMAS[self.table_name])


GTDB_DATA_DIR: Final[Path] = TEST_DATA_DIR / "gtdb"

TABLE_CONFIGS: Final[dict[str, XVsYTableConfig]] = {
    GTDB_VS_NCBI_TABLE: XVsYTableConfig(
        table_name=GTDB_VS_NCBI_TABLE,
        schema=GTDB_VS_NCBI_SCHEMA,
        output_schema=OUTPUT_SCHEMAS[GTDB_VS_NCBI_TABLE],
        transform_fn=transform_gtdb_vs_ncbi,
        list_col="ncbi_taxon_list",
        count_col="n_ncbi_taxa",
        suite=load_transform_case_suite(GTDB_DATA_DIR / GTDB_VS_NCBI_TABLE / "all_ranks.transform_cases.yaml"),
    ),
    NCBI_VS_GTDB_TABLE: XVsYTableConfig(
        table_name=NCBI_VS_GTDB_TABLE,
        schema=NCBI_VS_GTDB_SCHEMA,
        output_schema=OUTPUT_SCHEMAS[NCBI_VS_GTDB_TABLE],
        transform_fn=transform_ncbi_vs_gtdb,
        list_col="gtdb_taxon_list",
        count_col="n_gtdb_taxa",
        suite=load_transform_case_suite(GTDB_DATA_DIR / NCBI_VS_GTDB_TABLE / "all_ranks.transform_cases.yaml"),
    ),
}

ROW_CASE_PARAMS: Final[tuple[ParameterSet, ...]] = tuple(
    pytest.param(table_name, row_case, id=f"{table_name}-{row_case.id}")
    for table_name, cfg in TABLE_CONFIGS.items()
    for row_case in cfg.suite.rows
)


@pytest.mark.parametrize(("table_name", "row_case"), ROW_CASE_PARAMS)
def test_transform_gtdb_x_vs_y_paired_stage_cases(table_name: str, row_case: RowTransformCase) -> None:
    """Verify per-row, per-column ``gtdb_vs_ncbi`` and ``ncbi_vs_gtdb`` expectations across all three stages."""
    cfg = TABLE_CONFIGS[table_name]
    validated_schema = cfg.load_validated_schema()
    raw_path = cfg.suite.raw_path(GTDB_DATA_DIR)
    assert raw_path is not None
    post_qsv_path = cfg.suite.post_qsv_path(GTDB_DATA_DIR)

    raw_row = read_raw_xsv_rows(raw_path, validated_schema, indices=(row_case.row_index,))[0]
    post_qsv_csv_row = read_csv_string_rows(post_qsv_path, indices=(row_case.row_index,))[0]
    pre_table = read_validated_csv_slice_table(post_qsv_path, cfg.schema, indices=(row_case.row_index,))
    ctx = TransformContext.for_source(table_name, cfg.suite.post_qsv_source)

    routed = cfg.transform_fn(pre_table, ctx)

    assert list(routed) == [table_name]
    out_table = routed[table_name]
    out_table.validate(full=True)
    assert out_table.schema.equals(cfg.output_schema, check_metadata=True)
    assert_row_stage_case(
        raw_row=raw_row,
        post_qsv_csv_row=post_qsv_csv_row,
        pre_transform_table=pre_table,
        post_transform_table=out_table,
        row_case=row_case,
    )
    out_row = out_table.to_pylist()[0]
    items = out_row[cfg.list_col]
    assert len(items) == out_row[cfg.count_col]
    assert all(item is not None for item in items)


@pytest.mark.parametrize("table_name", tuple(TABLE_CONFIGS), ids=tuple(TABLE_CONFIGS))
def test_transform_gtdb_x_vs_y_all_stages_match_case_suite(
    table_name: str,
    qsv_cmd: str,
    tmp_path: Path,
) -> None:
    """Verify continuity across derived CSV, qsv CSV bytes, stage JSON pairs, selection metadata, and YAML cases."""
    cfg = TABLE_CONFIGS[table_name]
    raw_path = cfg.suite.raw_path(GTDB_DATA_DIR)
    selection_path = cfg.suite.selection_path(GTDB_DATA_DIR)
    pre_stage_path = cfg.suite.pre_transform_stage_path(GTDB_DATA_DIR)
    post_stage_path = cfg.suite.post_transform_stage_path(GTDB_DATA_DIR)
    assert raw_path is not None
    assert selection_path is not None
    assert pre_stage_path is not None
    assert post_stage_path is not None
    post_qsv_path = cfg.suite.post_qsv_path(GTDB_DATA_DIR)

    staged_raw = tmp_path / raw_path.name
    shutil.copy2(raw_path, staged_raw)
    work_paths = XsvWorkPaths.create(
        qsv_cmd=qsv_cmd,
        validated_schema=cfg.load_validated_schema(),
        work_dir=tmp_path / "work",
    )

    outcome = stage_and_validate_local_xsv(
        staged_raw,
        f"{table_name}/{raw_path.name}",
        work_paths,
        prefix=table_name,
    )

    assert outcome.errors == []
    assert outcome.validated_file_path is not None
    assert outcome.validated_file_path.read_bytes() == post_qsv_path.read_bytes()

    pre_table = read_validated_csv_slice_table(outcome.validated_file_path, cfg.schema)
    assert serialize_table_rows(pre_table) == load_json_records(pre_stage_path)

    ctx = TransformContext.for_source(table_name, cfg.suite.post_qsv_source)
    routed = cfg.transform_fn(pre_table, ctx)

    assert list(routed) == [table_name]
    out_table = routed[table_name]
    out_table.validate(full=True)
    assert out_table.schema.equals(cfg.output_schema, check_metadata=True)
    assert serialize_table_rows(out_table) == load_json_records(post_stage_path)

    selection_records = load_json_records(selection_path)
    assert len(selection_records) == len(cfg.suite.rows)
    for idx, (row_case, sel) in enumerate(zip(cfg.suite.rows, selection_records, strict=True)):
        assert (idx, row_case.source_row, list(row_case.matched_criteria)) == (
            sel["output_index"],
            sel["source_row"],
            sel["matched_criteria"],
        )
