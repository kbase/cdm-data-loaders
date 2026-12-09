"""DuckDB CSV reader for XSV files cleaned and validated by :mod:`cdm_data_loaders.validation.jsonschema.xsv.qsv`."""

from collections.abc import Generator, Sequence
from pathlib import Path
from typing import Any

import duckdb
import pyarrow as pa

from cdm_data_loaders.core.buffer import DEFAULT_BUFFER_MAX_ITEMS
from cdm_data_loaders.core.transforms.routing import align_and_cast_table
from cdm_data_loaders.validation.jsonschema.xsv_config import STANDARD_DELIMITER, STANDARD_QUOTE


def resolve_duckdb_column_config(
    headers: Sequence[str],
    pa_schema: pa.Schema | None = None,
) -> dict[str, Any]:
    """Derive DuckDB CSV reader column-type and nullability kwargs from ordered headers and a PyArrow schema.

    Maps each column in ``headers`` to its DuckDB SQL type string derived from ``pa_schema`` via
    ``duckdb.from_arrow``, defaulting columns absent from ``pa_schema`` to ``"VARCHAR"``. Non-nullable string
    columns present in ``headers`` are listed in ``force_not_null`` so empty cells remain ``""`` rather than
    ``None``.

    :param headers: Ordered column header names matching the standardized CSV file.
    :type headers: Sequence[str]
    :param pa_schema: Target PyArrow schema for the XSV table, or ``None``.
    :type pa_schema: pa.Schema | None
    :return: Keyword arguments (``columns`` and optional ``force_not_null``) for DuckDB ``read_csv``.
    :rtype: dict[str, Any]
    :raises TypeError: If ``headers`` is a ``str``/``bytes`` or contains non-string or empty entries.
    :raises ValueError: If ``headers`` is empty or contains duplicate column names.
    """
    if isinstance(headers, (str, bytes)) or not all(isinstance(col, str) and col for col in headers):
        err_msg = "headers must be a sequence of non-empty strings"
        raise TypeError(err_msg)
    if not headers:
        err_msg = "headers must not be empty"
        raise ValueError(err_msg)
    if len(set(headers)) != len(headers):
        err_msg = "headers must not contain duplicates"
        raise ValueError(err_msg)

    pa_dtypes: dict[str, str] = {}
    force_not_null: list[str] = []
    if pa_schema is not None and len(pa_schema) > 0:
        pa_dtypes = dict(
            zip(
                pa_schema.names,
                [str(dtype) for dtype in duckdb.from_arrow(pa_schema.empty_table()).dtypes],
                strict=True,
            )
        )
        header_set = set(headers)
        force_not_null = [
            field.name
            for field in pa_schema
            if field.name in header_set
            and (pa.types.is_string(field.type) or pa.types.is_large_string(field.type))
            and not field.nullable
        ]

    columns = {col: pa_dtypes.get(col, "VARCHAR") for col in headers}
    config: dict[str, Any] = {"columns": columns}
    if force_not_null:
        config["force_not_null"] = force_not_null
    return config


def _coerce_batch_to_table(batch: pa.RecordBatch, pa_schema: pa.Schema | None) -> pa.Table:
    """Wrap a DuckDB ``RecordBatch`` in a ``pa.Table`` and align it to ``pa_schema`` when supplied.

    :param batch: DuckDB Arrow record batch.
    :type batch: pa.RecordBatch
    :param pa_schema: Optional target PyArrow schema.
    :type pa_schema: pa.Schema | None
    :return: Aligned PyArrow table.
    :rtype: pa.Table
    """
    table = pa.Table.from_batches([batch])
    if pa_schema is None:
        return table
    return align_and_cast_table(table, pa_schema)


def read_validated_rows(
    xsv_path: Path,
    headers: Sequence[str],
    pa_schema: pa.Schema | None = None,
    *,
    chunk_size: int = DEFAULT_BUFFER_MAX_ITEMS,
    use_pyarrow: bool = False,
) -> Generator[dict[str, Any] | pa.Table, Any, Any]:
    """Read a standardized CSV file via ``duckdb.connect().read_csv``, coercing columns to schema types on read.

    Expects a headered CSV file using comma delimiters, ``"`` quoting, and doubled ``""`` escapes as written by
    :func:`clean_validate_file`. Passes ``headers`` and resolved DuckDB column types directly to ``read_csv`` with
    ``auto_detect=False`` so file headers do not need to be re-parsed in Python. When ``use_pyarrow`` is ``True``,
    yields ``pa.Table`` chunks (aligned to ``pa_schema`` when provided); when ``False``, yields row dicts.

    :param xsv_path: Path to the cleaned, validated CSV file.
    :type xsv_path: Path
    :param headers: Ordered column header names expected in ``xsv_path``.
    :type headers: Sequence[str]
    :param pa_schema: Optional target PyArrow schema configuring DuckDB column types and ``pa.Table`` alignment.
    :type pa_schema: pa.Schema | None
    :param chunk_size: Maximum number of rows per yielded PyArrow batch or fetch page.
    :type chunk_size: int
    :param use_pyarrow: When ``True``, yield ``pa.Table`` batches; otherwise yield row dicts.
    :type use_pyarrow: bool
    :yield: Row dicts (when ``use_pyarrow=False``) or ``pa.Table`` chunks (when ``use_pyarrow=True``).
    :rtype: Generator[dict[str, Any] | pa.Table, Any, Any]
    :raises ValueError: If ``headers`` is empty or contains duplicate column names.
    """
    column_config = resolve_duckdb_column_config(headers, pa_schema)
    with duckdb.connect() as conn:
        file_data = conn.read_csv(
            str(xsv_path),
            header=True,
            delimiter=STANDARD_DELIMITER,
            quotechar=STANDARD_QUOTE,
            escapechar=STANDARD_QUOTE,
            auto_detect=False,
            **column_config,
        )
        if use_pyarrow:
            for batch in file_data.to_arrow_reader(batch_size=chunk_size):
                if batch.num_rows == 0:
                    continue
                yield _coerce_batch_to_table(batch, pa_schema)
        else:
            columns = file_data.columns
            while rows := file_data.fetchmany(chunk_size):
                for row in rows:
                    yield dict(zip(columns, row, strict=True))
