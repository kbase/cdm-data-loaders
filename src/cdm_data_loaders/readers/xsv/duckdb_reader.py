"""DuckDB CSV/TSV reader for XSV files cleaned and validated by :mod:`cdm_data_loaders.readers.xsv.qsv`."""

import csv
from collections.abc import Generator
from pathlib import Path
from typing import Any, TypedDict, Unpack

import duckdb
import pyarrow as pa

from cdm_data_loaders.core.buffer import DEFAULT_BUFFER_MAX_ITEMS
from cdm_data_loaders.core.transforms.routing import align_and_cast_table
from cdm_data_loaders.validation.jsonschema.xsv.utils import read_header_if_data_present
from cdm_data_loaders.validation.jsonschema.xsv_config import QSV_DEFAULTS


class DuckDbReadOptions(TypedDict, total=False):
    """Optional keyword arguments configuring :func:`read_validated_rows`."""

    delimiter: str
    quote: str | None
    escape: str | None
    chunk_size: int
    use_pyarrow: bool


def resolve_duckdb_column_config(pa_schema: pa.Schema | None) -> dict[str, Any]:
    """Derive DuckDB CSV reader column-type and nullability kwargs from a PyArrow schema.

    Maps each field in ``pa_schema`` to a ``DuckDBPyType`` via ``duckdb.from_arrow``. Columns absent from ``pa_schema``
    default to nullable ``VARCHAR`` via ``auto_type_candidates=["VARCHAR"]``. Non-nullable string columns are listed in
    ``force_not_null`` so empty cells remain ``""`` rather than ``None``.

    :param pa_schema: Target PyArrow schema for the XSV table, or ``None``.
    :type pa_schema: pa.Schema | None
    :return: Keyword arguments for DuckDB ``from_csv_auto``.
    :rtype: dict[str, Any]
    """
    config: dict[str, Any] = {"auto_type_candidates": ["VARCHAR"]}
    if pa_schema is None or len(pa_schema) == 0:
        return config

    dtypes = dict(
        zip(
            pa_schema.names,
            duckdb.from_arrow(pa_schema.empty_table()).dtypes,
            strict=True,
        )
    )
    force_not_null = [
        field.name
        for field in pa_schema
        if (pa.types.is_string(field.type) or pa.types.is_large_string(field.type)) and not field.nullable
    ]
    config["dtype"] = dtypes
    if force_not_null:
        config["force_not_null"] = force_not_null
    return config


def _parse_header_columns(
    header_line: str,
    delimiter: str,
    quote_char: str,
    escape: str | None,
) -> set[str]:
    """Parse stripped column names from a header line string.

    :param header_line: Raw header line text.
    :type header_line: str
    :param delimiter: Field delimiter character.
    :type delimiter: str
    :param quote_char: Quote character.
    :type quote_char: str
    :param escape: Optional escape character.
    :type escape: str | None
    :return: Set of stripped header column names.
    :rtype: set[str]
    """
    row = next(
        csv.reader(
            [header_line],
            delimiter=delimiter,
            quotechar=quote_char,
            escapechar=escape,
            doublequote=escape is None,
        )
    )
    return {col.strip() for col in row}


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
    pa_schema: pa.Schema | None = None,
    **options: Unpack[DuckDbReadOptions],
) -> Generator[dict[str, Any] | pa.Table, Any, Any]:
    """Read a cleaned, validated XSV file via ``duckdb.connect().from_csv_auto``, coercing columns to schema types on read.

    The file carries a header row matching the schema's column names, as produced by :func:`clean_validate_file`. When
    ``use_pyarrow`` is ``True``, yields ``pa.Table`` chunks (aligned to ``pa_schema`` when provided); when ``False``,
    yields row dicts.

    :param xsv_path: Path to the cleaned, validated XSV file.
    :type xsv_path: Path
    :param pa_schema: Optional target PyArrow schema configuring DuckDB column types and ``pa.Table`` alignment.
    :type pa_schema: pa.Schema | None
    :param options: Optional delimiter, quote, escape, chunk size, and ``use_pyarrow`` flags.
    :type options: Unpack[DuckDbReadOptions]
    :yield: Row dicts (when ``use_pyarrow=False``) or ``pa.Table`` chunks (when ``use_pyarrow=True``).
    :rtype: Generator[dict[str, Any] | pa.Table, Any, Any]
    """
    header_line = read_header_if_data_present(xsv_path)
    if header_line is None:
        return

    delimiter = options.get("delimiter", QSV_DEFAULTS["delimiter"])
    quote = options.get("quote", QSV_DEFAULTS["quote"])
    escape = options.get("escape", QSV_DEFAULTS["escape"])
    chunk_size = options.get("chunk_size", DEFAULT_BUFFER_MAX_ITEMS)
    use_pyarrow = options.get("use_pyarrow", False)

    quote_char = quote or QSV_DEFAULTS["quote"]
    duckdb_schema = pa_schema

    if pa_schema is not None:
        header_cols = _parse_header_columns(header_line, delimiter, quote_char, escape)
        duckdb_schema = pa.schema([field for field in pa_schema if field.name in header_cols])

    with duckdb.connect() as conn:
        file_data = conn.from_csv_auto(
            str(xsv_path),
            header=True,
            delimiter=delimiter,
            quotechar=quote_char,
            escapechar=escape or quote_char,
            **resolve_duckdb_column_config(duckdb_schema),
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
