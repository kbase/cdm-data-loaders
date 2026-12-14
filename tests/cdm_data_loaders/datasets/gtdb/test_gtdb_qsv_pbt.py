"""Hypothesis JSON Schema property-based tests for ``qsv`` validation of GTDB schemas."""

from __future__ import annotations

import shutil
from typing import TYPE_CHECKING, Any, Final

import pytest
from hypothesis import HealthCheck, given, settings
from hypothesis import strategies as st
from jsonschema import Draft202012Validator, FormatChecker

from cdm_data_loaders.core.xsv_staging import XsvWorkPaths, stage_and_validate_local_xsv
from cdm_data_loaders.schemas.gtdb.schema import (
    GTDB_METADATA_TABLE,
    GTDB_TAXONOMY_TABLE,
    GTDB_VS_NCBI_TABLE,
    NCBI_VS_GTDB_TABLE,
)
from tests.cdm_data_loaders.datasets.gtdb._hypothesis_helpers import (
    invalid_row_strategy,
    load_gtdb_validated_schema,
    read_validated_csv_rows,
    serialize_rows_to_xsv,
    valid_row_strategy,
)

if TYPE_CHECKING:
    from pathlib import Path

    from cdm_data_loaders.core.xsv_staging import LocalCleanValidateOutcome
    from cdm_data_loaders.validation.jsonschema.models import ValidatedXsvSchema

GTDB_TABLES: Final[tuple[str, ...]] = (
    GTDB_METADATA_TABLE,
    GTDB_TAXONOMY_TABLE,
    GTDB_VS_NCBI_TABLE,
    NCBI_VS_GTDB_TABLE,
)

PRIMARY_ID_COLUMN: Final[dict[str, str]] = {
    GTDB_METADATA_TABLE: "accession",
    GTDB_TAXONOMY_TABLE: "ncbi_id",
    GTDB_VS_NCBI_TABLE: "gtdb_taxon",
    NCBI_VS_GTDB_TABLE: "ncbi_taxon",
}


def _distinct_marker(table_name: str, index: int) -> str:
    """Return a valid primary-column identifier guaranteed distinct from random Hypothesis outputs."""
    if table_name in (GTDB_METADATA_TABLE, GTDB_TAXONOMY_TABLE):
        return f"RS_GCF_{900000000 + index}.9"
    return f"p__VALID_MARKER_{index}"


def _run_qsv_on_rows(
    tmp_path: Path,
    qsv_cmd: str,
    table_name: str,
    validated_schema: ValidatedXsvSchema,
    rows: list[dict[str, Any]],
    *,
    use_none_sentinel: bool = False,
    extra_raw_lines: tuple[str, ...] = (),
) -> LocalCleanValidateOutcome:
    """Serialize ``rows`` into XSV, run ``qsv`` clean/validate in a clean work dir, and return outcome."""
    work_dir = tmp_path / "work"
    shutil.rmtree(work_dir, ignore_errors=True)
    ext = ".tsv" if validated_schema.xsv_config.delimiter == "\t" else ".csv"
    input_path = tmp_path / f"{table_name}{ext}"
    input_path.write_text(
        serialize_rows_to_xsv(
            rows,
            validated_schema,
            use_none_sentinel=use_none_sentinel,
            extra_raw_lines=extra_raw_lines,
        ),
        encoding="utf-8",
    )
    work_paths = XsvWorkPaths.create(
        qsv_cmd=qsv_cmd,
        validated_schema=validated_schema,
        work_dir=work_dir,
    )
    return stage_and_validate_local_xsv(
        input_path,
        f"{table_name}/{input_path.name}",
        work_paths,
        prefix=table_name,
    )


@pytest.mark.pbt
@pytest.mark.parametrize(
    ("table_name", "use_none_sentinel"),
    [
        pytest.param(GTDB_METADATA_TABLE, False, id="gtdb_metadata-empty-nulls"),
        pytest.param(GTDB_METADATA_TABLE, True, id="gtdb_metadata-none-sentinel"),
        pytest.param(GTDB_TAXONOMY_TABLE, False, id="gtdb_taxonomy"),
        pytest.param(GTDB_VS_NCBI_TABLE, False, id="gtdb_vs_ncbi"),
        pytest.param(NCBI_VS_GTDB_TABLE, False, id="ncbi_vs_gtdb"),
    ],
)
@settings(
    max_examples=8, deadline=None, suppress_health_check=[HealthCheck.function_scoped_fixture, HealthCheck.too_slow]
)
@given(data=st.data())
def test_qsv_accepts_hypothesis_valid_rows(
    table_name: str,
    use_none_sentinel: bool,
    data: st.DataObject,
    qsv_cmd: str,
    tmp_path: Path,
) -> None:
    """Valid Hypothesis-generated rows for every GTDB schema pass Draft 2020-12 and qsv validation."""
    validated = load_gtdb_validated_schema(table_name)
    rows = data.draw(st.lists(valid_row_strategy(table_name, validated_schema=validated), min_size=1, max_size=3))
    validator = Draft202012Validator(validated.qsv_schema, format_checker=FormatChecker())
    for row in rows:
        validator.validate(row)

    outcome = _run_qsv_on_rows(
        tmp_path,
        qsv_cmd,
        table_name,
        validated,
        rows,
        use_none_sentinel=use_none_sentinel,
    )

    assert outcome.errors == []
    assert outcome.validated_file_path is not None
    assert len(read_validated_csv_rows(outcome.validated_file_path)) == len(rows)


@pytest.mark.pbt
@pytest.mark.parametrize("table_name", GTDB_TABLES, ids=GTDB_TABLES)
@settings(
    max_examples=8, deadline=None, suppress_health_check=[HealthCheck.function_scoped_fixture, HealthCheck.too_slow]
)
@given(data=st.data())
def test_qsv_filters_hypothesis_invalid_rows_from_mixed_batch(
    table_name: str,
    data: st.DataObject,
    qsv_cmd: str,
    tmp_path: Path,
) -> None:
    """Mixed batches preserve Hypothesis-generated valid rows while filtering invalid and ragged rows."""
    validated = load_gtdb_validated_schema(table_name)
    id_col = PRIMARY_ID_COLUMN[table_name]
    valid_rows = data.draw(st.lists(valid_row_strategy(table_name, validated_schema=validated), min_size=1, max_size=2))
    expected_ids: list[str] = []
    for idx, row in enumerate(valid_rows):
        marker = _distinct_marker(table_name, idx)
        row[id_col] = marker
        expected_ids.append(marker)

    invalid_pairs = data.draw(
        st.lists(invalid_row_strategy(table_name, validated_schema=validated), min_size=1, max_size=3)
    )
    invalid_rows = [row for _, row in invalid_pairs]
    delim = validated.xsv_config.delimiter
    ragged_wide = f"ONLY_ONE_COL_ROW{delim}" + delim.join(["x"] * len(validated.headers))
    ragged_lines = ("ONLY_ONE_COL", ragged_wide)

    outcome = _run_qsv_on_rows(
        tmp_path,
        qsv_cmd,
        table_name,
        validated,
        [*valid_rows, *invalid_rows],
        extra_raw_lines=ragged_lines,
    )

    assert outcome.validated_file_path is not None
    surviving = read_validated_csv_rows(outcome.validated_file_path)
    assert [row[id_col] for row in surviving] == expected_ids
    assert len(outcome.errors) >= 1


@pytest.mark.pbt
@pytest.mark.parametrize("table_name", GTDB_TABLES, ids=GTDB_TABLES)
@settings(
    max_examples=6, deadline=None, suppress_health_check=[HealthCheck.function_scoped_fixture, HealthCheck.too_slow]
)
@given(data=st.data())
def test_qsv_rejects_all_invalid_hypothesis_batch(
    table_name: str,
    data: st.DataObject,
    qsv_cmd: str,
    tmp_path: Path,
) -> None:
    """Batches containing only Hypothesis-generated invalid rows produce no validated output."""
    validated = load_gtdb_validated_schema(table_name)
    invalid_pairs = data.draw(
        st.lists(invalid_row_strategy(table_name, validated_schema=validated), min_size=1, max_size=3)
    )
    invalid_rows = [row for _, row in invalid_pairs]

    outcome = _run_qsv_on_rows(tmp_path, qsv_cmd, table_name, validated, invalid_rows)

    assert outcome.validated_file_path is None
    assert len(outcome.errors) >= 1


@pytest.mark.pbt
@pytest.mark.parametrize(
    ("table_name", "field_updates", "extra_raw_lines"),
    [
        pytest.param(GTDB_METADATA_TABLE, {"accession": "BAD_ACCESSION"}, (), id="metadata-bad-accession-pattern"),
        pytest.param(GTDB_METADATA_TABLE, {"ambiguous_bases": -1}, (), id="metadata-negative-ambiguous-bases"),
        pytest.param(GTDB_METADATA_TABLE, {"genome_size": "123.45"}, (), id="metadata-float-in-genome-size"),
        pytest.param(GTDB_METADATA_TABLE, {"contig_count": "not_an_int"}, (), id="metadata-string-in-contig-count"),
        pytest.param(GTDB_METADATA_TABLE, {"checkm2_completeness": 100.5}, (), id="metadata-completeness-above-max"),
        pytest.param(
            GTDB_METADATA_TABLE, {"checkm2_model": "UnknownModel"}, (), id="metadata-invalid-checkm2-model-enum"
        ),
        pytest.param(GTDB_METADATA_TABLE, {"ncbi_date": "2024-02-30"}, (), id="metadata-invalid-calendar-date"),
        pytest.param(GTDB_METADATA_TABLE, {"ambiguous_bases": "none"}, (), id="metadata-none-in-non-null-col"),
        pytest.param(GTDB_METADATA_TABLE, {"ncbi_assembly_name": ""}, (), id="metadata-empty-required-string"),
        pytest.param(GTDB_METADATA_TABLE, {"ncbi_organism_name": "short"}, (), id="metadata-below-minlength"),
        pytest.param(GTDB_METADATA_TABLE, None, ("ONLY_ONE_COL",), id="metadata-ragged-short-row"),
        pytest.param(GTDB_TAXONOMY_TABLE, {"ncbi_id": "BAD_ACCESSION"}, (), id="taxonomy-bad-ncbi-id-pattern"),
        pytest.param(GTDB_TAXONOMY_TABLE, {"ncbi_id": "RS_GCF_1.1"}, (), id="taxonomy-ncbi-id-below-minlength"),
        pytest.param(
            GTDB_TAXONOMY_TABLE, {"ncbi_id": "RS_GCF_123456789012.1"}, (), id="taxonomy-ncbi-id-above-maxlength"
        ),
        pytest.param(GTDB_TAXONOMY_TABLE, {"gtdb_id": "not_a_lineage"}, (), id="taxonomy-bad-gtdb-id-pattern"),
        pytest.param(
            GTDB_TAXONOMY_TABLE, {"gtdb_id": "d__;p__;c__;o__;f__;g__;s_"}, (), id="taxonomy-gtdb-id-below-minlength"
        ),
        pytest.param(GTDB_TAXONOMY_TABLE, {"gtdb_id": ""}, (), id="taxonomy-empty-gtdb-id"),
        pytest.param(GTDB_TAXONOMY_TABLE, None, ("RS_GCF_000000001.1",), id="taxonomy-ragged-short-row"),
        pytest.param(
            GTDB_TAXONOMY_TABLE,
            None,
            ("RS_GCF_000000001.1\td__A;p__B;c__C;o__D;f__E;g__F;s__G\textra",),
            id="taxonomy-ragged-wide-row",
        ),
    ],
)
@settings(
    max_examples=2, deadline=None, suppress_health_check=[HealthCheck.function_scoped_fixture, HealthCheck.too_slow]
)
@given(data=st.data())
def test_qsv_filters_targeted_metadata_and_taxonomy_constraint_violations(
    table_name: str,
    field_updates: dict[str, Any] | None,
    extra_raw_lines: tuple[str, ...],
    data: st.DataObject,
    qsv_cmd: str,
    tmp_path: Path,
) -> None:
    """Every metadata and taxonomy constraint violation is filtered out by qsv while valid rows survive."""
    validated = load_gtdb_validated_schema(table_name)
    id_col = PRIMARY_ID_COLUMN[table_name]
    valid_row = data.draw(valid_row_strategy(table_name, validated_schema=validated))
    valid_marker = _distinct_marker(table_name, 0)
    valid_row[id_col] = valid_marker

    rows: list[dict[str, Any]] = [valid_row]
    if field_updates is not None:
        bad_row = {**data.draw(valid_row_strategy(table_name, validated_schema=validated)), **field_updates}
        if id_col not in field_updates:
            bad_row[id_col] = _distinct_marker(table_name, 1)
        rows.append(bad_row)

    outcome = _run_qsv_on_rows(
        tmp_path,
        qsv_cmd,
        table_name,
        validated,
        rows,
        extra_raw_lines=extra_raw_lines,
    )

    assert outcome.validated_file_path is not None
    surviving = read_validated_csv_rows(outcome.validated_file_path)
    assert [row[id_col] for row in surviving] == [valid_marker]
    assert len(outcome.errors) >= 1
