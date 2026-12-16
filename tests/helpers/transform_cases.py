"""Reusable loader and assertion helpers for 3-stage column-level table transform fixtures."""

import csv
import gzip
import itertools
import json
from collections.abc import Mapping, Sequence
from functools import partial
from pathlib import Path
from typing import Any

import pyarrow as pa
from pydantic import BaseModel, ConfigDict

from cdm_data_loaders.core.transforms.routing import align_and_cast_table
from cdm_data_loaders.utils.json_utils import json_default_scalar
from cdm_data_loaders.validation.jsonschema.models import ValidatedXsvSchema
from cdm_data_loaders.validation.jsonschema.xsv_config import HeaderDialect
from specs._loader.yaml_io import load_yaml_dict


class ColumnTransformCase(BaseModel):
    """Expected values across raw, post-``qsv``, and post-transform stages for one column."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    raw: str | None = None
    post_qsv: Any
    post_transform: Any


class RowTransformCase(BaseModel):
    """Expected column transformations and source metadata for one fixture row."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    id: str
    row_index: int
    value_type: str | None = None
    source_row: int | None = None
    matched_criteria: tuple[str, ...] = ()
    columns: dict[str, ColumnTransformCase]


class TransformCaseSuite(BaseModel):
    """Collection of 3-stage column-level transform cases anchored to fixture files."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    table: str
    raw_source: str | None = None
    raw_gzip_source: str | None = None
    post_qsv_source: str
    selection_source: str | None = None
    pre_transform_stage_source: str | None = None
    post_transform_stage_source: str | None = None
    rows: tuple[RowTransformCase, ...]

    def post_qsv_path(self, base_dir: Path) -> Path:
        """Resolve the standardized post-``qsv`` CSV fixture path against ``base_dir``.

        :param Path base_dir: base directory for relative fixture paths
        :return Path: resolved path to the post-``qsv`` CSV fixture
        """
        return base_dir / self.post_qsv_source

    def raw_path(self, base_dir: Path) -> Path | None:
        """Resolve the optional raw input fixture path against ``base_dir``.

        :param Path base_dir: base directory for relative fixture paths
        :return Path | None: resolved path to the raw fixture or ``None`` if unset
        """
        return None if self.raw_source is None else base_dir / self.raw_source

    def raw_gzip_path(self, base_dir: Path) -> Path | None:
        """Resolve the optional gzipped raw input fixture path against ``base_dir``.

        :param Path base_dir: base directory for relative fixture paths
        :return Path | None: resolved path to the gzipped raw fixture or ``None`` if unset
        """
        return None if self.raw_gzip_source is None else base_dir / self.raw_gzip_source

    def selection_path(self, base_dir: Path) -> Path | None:
        """Resolve the optional sample selection metadata path against ``base_dir``.

        :param Path base_dir: base directory for relative fixture paths
        :return Path | None: resolved path to the selection JSON file or ``None`` if unset
        """
        return None if self.selection_source is None else base_dir / self.selection_source

    def pre_transform_stage_path(self, base_dir: Path) -> Path | None:
        """Resolve the optional pre-transform stage snapshot JSON path against ``base_dir``.

        :param Path base_dir: base directory for relative fixture paths
        :return Path | None: resolved path to the pre-transform JSON snapshot or ``None`` if unset
        """
        return None if self.pre_transform_stage_source is None else base_dir / self.pre_transform_stage_source

    def post_transform_stage_path(self, base_dir: Path) -> Path | None:
        """Resolve the optional post-transform stage snapshot JSON path against ``base_dir``.

        :param Path base_dir: base directory for relative fixture paths
        :return Path | None: resolved path to the post-transform JSON snapshot or ``None`` if unset
        """
        return None if self.post_transform_stage_source is None else base_dir / self.post_transform_stage_source


def load_transform_case_suite(yaml_path: Path) -> TransformCaseSuite:
    """Load and validate a 3-stage column-level transform case suite from YAML.

    :param Path yaml_path: path to the ``.transform_cases.yaml`` fixture manifest
    :return TransformCaseSuite: validated transform case suite
    """
    return TransformCaseSuite.model_validate(load_yaml_dict(yaml_path))


def _read_xsv_dict_rows(
    file_path: Path,
    *,
    csv_kwargs: Mapping[str, Any],
    fieldnames: Sequence[str] | None = None,
    indices: Sequence[int] | None = None,
) -> list[dict[str, str]]:
    """Read selected (or all) XSV records as string dictionaries from plain or gzipped files.

    :param Path file_path: path to plain or ``.gz`` XSV file
    :param Mapping[str, Any] csv_kwargs: dialect keyword arguments forwarded to ``csv.DictReader``
    :param Sequence[str] | None fieldnames: explicit column headers for headerless inputs
    :param Sequence[int] | None indices: optional zero-based data row indices to extract
    :return list[dict[str, str]]: selected records mapped from header to raw string value
    """
    if indices is not None and not indices:
        return []
    opener = gzip.open if file_path.suffix == ".gz" else Path.open
    with opener(file_path, "rt", encoding="utf-8", newline="") as fh:
        reader = csv.DictReader(fh, fieldnames=fieldnames, **csv_kwargs)
        if indices is None:
            return list(reader)
        stop = max(indices) + 1
        buffered = list(itertools.islice(reader, stop))
        return [buffered[idx] for idx in indices]


def read_raw_xsv_rows(
    raw_path: Path,
    validated_schema: ValidatedXsvSchema,
    *,
    indices: Sequence[int] | None = None,
) -> list[dict[str, str]]:
    """Read raw input XSV rows using the schema's configured dialect and header layout.

    :param Path raw_path: path to the raw plain or ``.gz`` XSV fixture
    :param ValidatedXsvSchema validated_schema: validated XSV schema defining dialect and headers
    :param Sequence[int] | None indices: optional zero-based data row indices to extract
    :return list[dict[str, str]]: raw cell strings keyed by column name
    """
    dialect = HeaderDialect.from_xsv_config(validated_schema.xsv_config)
    fieldnames = None if validated_schema.xsv_config.has_header_line else list(validated_schema.headers)
    return _read_xsv_dict_rows(
        raw_path,
        csv_kwargs=dialect.csv_kwargs(),
        fieldnames=fieldnames,
        indices=indices,
    )


def read_csv_string_rows(
    csv_path: Path,
    *,
    indices: Sequence[int] | None = None,
) -> list[dict[str, str]]:
    """Read standardized post-``qsv`` CSV rows as raw string dictionaries.

    :param Path csv_path: path to standardized post-``qsv`` ``.csv`` or ``.csv.gz`` fixture
    :param Sequence[int] | None indices: optional zero-based data row indices to extract
    :return list[dict[str, str]]: CSV cell strings keyed by column name
    """
    return _read_xsv_dict_rows(
        csv_path,
        csv_kwargs={"delimiter": ",", "quotechar": '"', "doublequote": True},
        indices=indices,
    )


def read_validated_csv_slice_table(
    csv_path: Path,
    schema: pa.Schema,
    *,
    indices: Sequence[int] | None = None,
) -> pa.Table:
    """Read selected data rows (or all rows) from a standardized post-``qsv`` CSV fixture into a ``pa.Table``.

    :param Path csv_path: path to standardized post-``qsv`` ``.csv`` or ``.csv.gz`` fixture
    :param pa.Schema schema: target PyArrow schema for the table
    :param Sequence[int] | None indices: optional zero-based data row indices to extract
    :return pa.Table: PyArrow table populated with selected fixture rows
    """
    if indices is not None and not indices:
        return schema.empty_table()
    raw_rows = read_csv_string_rows(csv_path, indices=indices)
    raw_schema = pa.schema([pa.field(field.name, pa.string(), nullable=field.nullable) for field in schema])
    normalized_rows: list[dict[str, str | None]] = [
        {field.name: None if field.nullable and raw_row[field.name] == "" else raw_row[field.name] for field in schema}
        for raw_row in raw_rows
    ]
    return align_and_cast_table(pa.Table.from_pylist(normalized_rows, schema=raw_schema), schema)


def serialize_table_rows(table: pa.Table) -> list[dict[str, Any]]:
    """Serialize ``table`` rows into JSON-comparable dictionaries via ``json_default_scalar``.

    :param pa.Table table: PyArrow table to serialize
    :return list[dict[str, Any]]: JSON-normalized list of row dictionaries
    """
    return json.loads(json.dumps(table.to_pylist(), default=partial(json_default_scalar, bytes_encoding="utf-8")))


def assert_row_stage_case(
    *,
    raw_row: Mapping[str, str],
    post_qsv_csv_row: Mapping[str, str],
    pre_transform_table: pa.Table,
    post_transform_table: pa.Table,
    row_case: RowTransformCase,
) -> None:
    """Assert per-column parity across raw, post-``qsv``, and post-transform stages for one row.

    :param Mapping[str, str] raw_row: raw XSV row dictionary before ``qsv`` cleaning
    :param Mapping[str, str] post_qsv_csv_row: standardized post-``qsv`` CSV row dictionary
    :param pa.Table pre_transform_table: single-row pre-transform PyArrow table
    :param pa.Table post_transform_table: single-row post-transform PyArrow table
    :param RowTransformCase row_case: expected 3-stage assertions for this row
    :return None: ``None``
    """
    assert pre_transform_table.num_rows == 1
    assert post_transform_table.num_rows == 1

    serialized_pre = serialize_table_rows(pre_transform_table)[0]
    serialized_post = serialize_table_rows(post_transform_table)[0]

    for col_name, col_case in row_case.columns.items():
        if "raw" in col_case.model_fields_set:
            assert raw_row[col_name] == col_case.raw, f"Case {row_case.id}: raw input drift in column {col_name!r}"
        if col_case.post_qsv is None:
            assert post_qsv_csv_row[col_name] == "", (
                f"Case {row_case.id}: expected empty CSV cell for null post_qsv in column {col_name!r}"
            )
        assert serialized_pre[col_name] == col_case.post_qsv, (
            f"Case {row_case.id}: post_qsv mismatch in column {col_name!r}"
        )
        assert serialized_post[col_name] == col_case.post_transform, (
            f"Case {row_case.id}: post_transform mismatch in column {col_name!r}"
        )

    passthrough_cols = [name for name in pre_transform_table.schema.names if name not in row_case.columns]
    for col_name in passthrough_cols:
        assert post_qsv_csv_row[col_name] == raw_row[col_name], (
            f"Case {row_case.id}: unexpected qsv rewrite in unlisted column {col_name!r}"
        )
    if passthrough_cols:
        assert post_transform_table.select(passthrough_cols).equals(
            pre_transform_table.select(passthrough_cols),
            check_metadata=True,
        )
