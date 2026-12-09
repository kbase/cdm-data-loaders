"""Model holding xsv parsing configuration."""

import csv
from collections.abc import Sequence
from dataclasses import dataclass
from enum import StrEnum
from io import StringIO
from typing import Any, Final, Self

from frozendict import frozendict
from pydantic import BaseModel, ConfigDict, Field

from cdm_data_loaders.utils.pydantic_utils import CharStr, NonEmptyStr

STANDARD_DELIMITER: Final[str] = "\t"
STANDARD_QUOTE: Final[str] = '"'
STANDARD_EXT: Final[str] = ".tsv"


class QuoteStyle(StrEnum):
    """Quoting style for qsv to use when writing xsv files."""

    all = "all"
    """Quote all fields."""

    necessary = "necessary"
    """Quotes fields only when necessary - when fields contain a quote, delimiter or record terminator. Quotes are also necessary when writing an empty record (which is indistinguishable from a record with one empty field)."""

    nonnumeric = "nonnumeric"
    """Quotes all fields that are non-numeric."""

    never = "never"
    """Never write quotes, even if the resulting XSV file is invalid."""


QUOTE_STYLE_TO_CSV: Final[frozendict[QuoteStyle, int]] = frozendict(
    {
        QuoteStyle.all: csv.QUOTE_ALL,
        QuoteStyle.necessary: csv.QUOTE_MINIMAL,
        QuoteStyle.nonnumeric: csv.QUOTE_NONNUMERIC,
        QuoteStyle.never: csv.QUOTE_NONE,
    }
)


@dataclass(frozen=True, slots=True)
class HeaderDialect:
    """Dialect options for serializing an XSV header record."""

    delimiter: str = STANDARD_DELIMITER
    quote: str = STANDARD_QUOTE
    escape: str | None = None
    quote_style: QuoteStyle = QuoteStyle.necessary
    comment_char: str | None = None

    @classmethod
    def from_xsv_config(cls, xsv_config: "XsvConfig", *, delimiter: str | None = None) -> Self:
        """Build a :class:`HeaderDialect` from an :class:`XsvConfig` instance.

        :param xsv_config: Source XSV parser configuration.
        :type xsv_config: XsvConfig
        :param delimiter: Optional delimiter override; defaults to ``xsv_config.delimiter``.
        :type delimiter: str | None
        :return: Populated header dialect.
        :rtype: Self
        """
        return cls(
            delimiter=xsv_config.delimiter if delimiter is None else delimiter,
            quote=xsv_config.quote,
            escape=xsv_config.escape,
            quote_style=QuoteStyle.necessary,
            comment_char=xsv_config.comment_char,
        )

    def csv_kwargs(self, *, no_quoting: bool = False) -> dict[str, Any]:
        """Return ``csv.reader`` / ``csv.writer`` dialect keyword arguments for this dialect.

        :param no_quoting: When ``True``, disable CSV quote parsing with ``csv.QUOTE_NONE``.
        :type no_quoting: bool
        :return: Dialect keyword dictionary for Python's ``csv`` module.
        :rtype: dict[str, Any]
        """
        if no_quoting:
            return {"delimiter": self.delimiter, "quoting": csv.QUOTE_NONE}
        return {
            "delimiter": self.delimiter,
            "quotechar": self.quote,
            "escapechar": self.escape,
            "doublequote": self.escape is None,
        }


def _write_csv_row(
    cells: Sequence[str],
    dialect: HeaderDialect,
    *,
    quoting: int,
    lineterminator: str,
) -> str:
    """Format ``cells`` as a single CSV record string.

    :param cells: Cell values to serialize.
    :type cells: Sequence[str]
    :param dialect: Header serialization dialect.
    :type dialect: HeaderDialect
    :param quoting: ``csv`` module quoting constant.
    :type quoting: int
    :param lineterminator: Trailing line terminator string.
    :type lineterminator: str
    :return: Serialized record string.
    :rtype: str
    """
    buf = StringIO()
    writer = csv.writer(
        buf,
        **dialect.csv_kwargs(),
        quoting=quoting,
        lineterminator=lineterminator,
    )
    writer.writerow(cells)
    return buf.getvalue()


def serialize_header_line(
    headers: Sequence[str],
    dialect: HeaderDialect | None = None,
    *,
    no_quoting: bool = False,
) -> bytes:
    """Serialize ``headers`` into a newline-terminated UTF-8 header record.

    :param headers: Ordered column header names.
    :type headers: Sequence[str]
    :param dialect: Dialect options controlling delimiter, quote, escape, quote style, and comment prefix.
    :type dialect: HeaderDialect | None
    :param no_quoting: When ``True``, join ``headers`` verbatim without quote characters.
    :type no_quoting: bool
    :return: UTF-8 encoded header line.
    :rtype: bytes
    :raises ValueError: If ``headers`` is empty.
    """
    if not headers:
        err_msg = "headers must not be empty"
        raise ValueError(err_msg)

    resolved = HeaderDialect() if dialect is None else dialect
    if no_quoting:
        return (resolved.delimiter.join(headers) + "\n").encode()

    quoting = QUOTE_STYLE_TO_CSV[resolved.quote_style]
    line = _write_csv_row(
        headers,
        resolved,
        quoting=quoting,
        lineterminator="\n",
    )
    encoded = line.encode()
    if resolved.comment_char is not None and resolved.quote_style != QuoteStyle.never:
        comment_prefix = resolved.comment_char.encode()[:1]
        if encoded.startswith(comment_prefix):
            first_cell = _write_csv_row(
                [headers[0]],
                resolved,
                quoting=csv.QUOTE_ALL,
                lineterminator="",
            )
            if len(headers) == 1:
                return (first_cell + "\n").encode()
            tail = _write_csv_row(
                headers[1:],
                resolved,
                quoting=quoting,
                lineterminator="\n",
            )
            return f"{first_cell}{resolved.delimiter}{tail}".encode()
    return encoded


QSV_DEFAULTS: Final[frozendict[str, Any]] = frozendict(
    {
        "delimiter": ",",
        "comment": None,
        "quote": '"',
        "escape": None,
        "quote_style": QuoteStyle.necessary,
    }
)
"""Default xsv parsing and writer values set by qsv."""


class XsvConfig(BaseModel):
    """Parser configuration for reading an xsv (delimiter-separated values) file."""

    model_config = ConfigDict(
        extra="forbid",
        frozen=True,
        populate_by_name=True,
    )

    headers: list[NonEmptyStr] = Field(
        ...,
        alias="x-headers",
        description="Ordered array of column headers for xsv files that lack a header line.",
        min_length=1,
    )
    has_header_line: bool = Field(
        ...,
        alias="x-has-header-line",
        description="Whether or not the file has a header line.",
    )
    delimiter: CharStr = Field(
        default=QSV_DEFAULTS["delimiter"],
        alias="x-delimiter",
        description="The delimiter used to demarcate columns in the xsv file. Must be a single character.",
    )
    comment_char: CharStr | None = Field(
        default=QSV_DEFAULTS["comment"],
        alias="x-comment-char",
        description="The comment character to use (single-byte; only the first byte of the UTF-8 encoding is matched). When set, lines starting with this byte will be skipped.",
    )
    quote: CharStr = Field(
        default=QSV_DEFAULTS["quote"],
        alias="x-quote",
        description="The quote character to use. qsv defaults to using '\"'.",
    )
    escape: CharStr | None = Field(
        default=QSV_DEFAULTS["escape"],
        alias="x-escape",
        description="The escape character to use. If not specified, quotes are escaped by doubling them.",
    )
    quote_policy: QuoteStyle = Field(
        default=QSV_DEFAULTS["quote_style"],
        alias="x-quote-style",
        description="Quoting style to use when writing XSV using qsv. Possible values: all, necessary, nonnumeric and never.\n\nAll: Quotes all fields. \nNecessary: Quotes fields only when necessary - when fields contain a quote, delimiter or record terminator. Quotes are also necessary when writing an empty record (which is indistinguishable from a record with one empty field).\nNonNumeric: Quotes all fields that are non-numeric.\nNever: Never write quotes, even if the resulting XSV file is invalid.",
    )
    null_regex: NonEmptyStr | None = Field(
        default=None,
        alias="x-null-regex",
        description="Regular expression capturing the strings that are used to represent NULL values. If this value is configured, null values will be replaced with an empty value during the qsv cleaning and validation steps prior to xsv file ingestion.",
    )
    null_cols: list[NonEmptyStr] | None = Field(
        default=None,
        alias="x-null-cols",
        description="List of columns in which the null regex is applicable; if not supplied, it is assumed that all columns may contain the NULL value.",
        min_length=1,
    )
