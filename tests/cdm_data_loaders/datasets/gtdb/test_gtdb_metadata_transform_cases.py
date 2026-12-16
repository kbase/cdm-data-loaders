"""Three-stage column-level transform tests for ``gtdb_metadata`` using ``all_metadata_r232.*`` fixtures."""

import shutil
from pathlib import Path
from typing import Final

import pytest

from cdm_data_loaders.core.registry import TransformContext
from cdm_data_loaders.core.xsv_staging import XsvWorkPaths, stage_and_validate_local_xsv
from cdm_data_loaders.datasets.gtdb.hooks import ENTITY_SCHEMAS, OUTPUT_SCHEMAS, transform_gtdb_metadata
from cdm_data_loaders.schemas.gtdb.schema import GTDB_METADATA_SCHEMA, GTDB_METADATA_TABLE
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

GTDB_DATA_DIR: Final[Path] = TEST_DATA_DIR / "gtdb"
ALL_METADATA_CASES_PATH: Final[Path] = GTDB_DATA_DIR / "gtdb_metadata" / "all_metadata_r232.transform_cases.yaml"
ALL_METADATA_SUITE: Final[TransformCaseSuite] = load_transform_case_suite(ALL_METADATA_CASES_PATH)


@pytest.fixture
def metadata_validated_schema() -> ValidatedXsvSchema:
    """Load the validated GTDB metadata XSV JSON Schema inside test isolation.

    :return ValidatedXsvSchema: validated ``gtdb_metadata`` XSV JSON Schema
    """
    return ValidatedXsvSchema.from_file(ENTITY_SCHEMAS[GTDB_METADATA_TABLE])


@pytest.mark.parametrize("row_case", ALL_METADATA_SUITE.rows, ids=[row.id for row in ALL_METADATA_SUITE.rows])
def test_transform_gtdb_metadata_paired_stage_cases(
    row_case: RowTransformCase,
    metadata_validated_schema: ValidatedXsvSchema,
) -> None:
    """Verify per-row, per-column ``gtdb_metadata`` expectations across raw, post-``qsv``, and post-transform stages."""
    raw_path = ALL_METADATA_SUITE.raw_path(GTDB_DATA_DIR)
    assert raw_path is not None
    post_qsv_path = ALL_METADATA_SUITE.post_qsv_path(GTDB_DATA_DIR)

    raw_row = read_raw_xsv_rows(raw_path, metadata_validated_schema, indices=(row_case.row_index,))[0]
    post_qsv_csv_row = read_csv_string_rows(post_qsv_path, indices=(row_case.row_index,))[0]
    pre_table = read_validated_csv_slice_table(
        post_qsv_path,
        GTDB_METADATA_SCHEMA,
        indices=(row_case.row_index,),
    )
    ctx = TransformContext.for_source(GTDB_METADATA_TABLE, ALL_METADATA_SUITE.post_qsv_source)

    routed = transform_gtdb_metadata(pre_table, ctx, release="232.0")

    assert list(routed) == [GTDB_METADATA_TABLE]
    out_table = routed[GTDB_METADATA_TABLE]
    out_table.validate(full=True)
    assert out_table.schema.equals(OUTPUT_SCHEMAS[GTDB_METADATA_TABLE], check_metadata=True)
    assert_row_stage_case(
        raw_row=raw_row,
        post_qsv_csv_row=post_qsv_csv_row,
        pre_transform_table=pre_table,
        post_transform_table=out_table.drop(["gtdb_release"]),
        row_case=row_case,
    )
    assert out_table.column("gtdb_release").to_pylist() == ["232.0"]


@pytest.mark.parametrize("raw_variant", ["tsv", "tsv_gz"], ids=["raw-tsv", "raw-tsv-gz"])
def test_transform_gtdb_metadata_all_stages_match_case_suite(
    raw_variant: str,
    qsv_cmd: str,
    tmp_path: Path,
    metadata_validated_schema: ValidatedXsvSchema,
) -> None:
    """Verify continuity across raw TSV/TSV.GZ, qsv CSV bytes, stage JSON pairs, selection metadata, and YAML cases."""
    raw_path = (
        ALL_METADATA_SUITE.raw_path(GTDB_DATA_DIR)
        if raw_variant == "tsv"
        else ALL_METADATA_SUITE.raw_gzip_path(GTDB_DATA_DIR)
    )
    selection_path = ALL_METADATA_SUITE.selection_path(GTDB_DATA_DIR)
    pre_stage_path = ALL_METADATA_SUITE.pre_transform_stage_path(GTDB_DATA_DIR)
    post_stage_path = ALL_METADATA_SUITE.post_transform_stage_path(GTDB_DATA_DIR)
    assert raw_path is not None
    assert selection_path is not None
    assert pre_stage_path is not None
    assert post_stage_path is not None
    post_qsv_path = ALL_METADATA_SUITE.post_qsv_path(GTDB_DATA_DIR)

    staged_raw = tmp_path / raw_path.name
    shutil.copy2(raw_path, staged_raw)
    work_paths = XsvWorkPaths.create(
        qsv_cmd=qsv_cmd,
        validated_schema=metadata_validated_schema,
        work_dir=tmp_path / "work",
    )

    outcome = stage_and_validate_local_xsv(
        staged_raw,
        f"{GTDB_METADATA_TABLE}/{raw_path.name}",
        work_paths,
        prefix=GTDB_METADATA_TABLE,
    )

    assert outcome.errors == []
    assert outcome.validated_file_path is not None
    assert outcome.validated_file_path.read_bytes() == post_qsv_path.read_bytes()

    pre_table = read_validated_csv_slice_table(outcome.validated_file_path, GTDB_METADATA_SCHEMA)
    assert serialize_table_rows(pre_table) == load_json_records(pre_stage_path)

    ctx = TransformContext.for_source(GTDB_METADATA_TABLE, ALL_METADATA_SUITE.post_qsv_source)
    routed = transform_gtdb_metadata(pre_table, ctx, release="232.0")

    assert list(routed) == [GTDB_METADATA_TABLE]
    out_table = routed[GTDB_METADATA_TABLE]
    out_table.validate(full=True)
    assert out_table.schema.equals(OUTPUT_SCHEMAS[GTDB_METADATA_TABLE], check_metadata=True)
    assert serialize_table_rows(out_table) == load_json_records(post_stage_path)

    selection_records = load_json_records(selection_path)
    assert len(selection_records) == len(ALL_METADATA_SUITE.rows)
    for row_case, sel in zip(ALL_METADATA_SUITE.rows, selection_records, strict=True):
        assert (row_case.value_type, row_case.source_row) == (sel["value_type"], sel["base_row"])
