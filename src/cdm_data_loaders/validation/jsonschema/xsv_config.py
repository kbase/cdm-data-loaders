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


class QuoteStyle(StrEnum):
    """Quoting style for qsv to use when writing xsv files.

    qsv defaults to using the `necessary` style.
    """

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

QSV_DEFAULTS: Final[frozendict[str, Any]] = frozendict(
    {
        "delimiter": ",",
        "comment": None,
        "quote": '"',
        "escape": None,
        "no_quoting": False,
        "quote_style": QuoteStyle.necessary,
    }
)
"""Default values set by qsv."""

STANDARD_DELIMITER: Final[str] = QSV_DEFAULTS["delimiter"]
STANDARD_QUOTE: Final[str] = QSV_DEFAULTS["quote"]
STANDARD_EXT: Final[str] = ".csv"


@dataclass(frozen=True, slots=True)
class HeaderDialect:
    """Dialect options for reading and serializing an XSV header record."""

    delimiter: str = STANDARD_DELIMITER
    quote: str = STANDARD_QUOTE
    escape: str | None = QSV_DEFAULTS["escape"]
    no_quoting: bool = QSV_DEFAULTS["no_quoting"]
    comment_char: str | None = QSV_DEFAULTS["comment"]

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
            no_quoting=xsv_config.no_quoting,
            comment_char=xsv_config.comment_char,
        )

    def csv_kwargs(self) -> dict[str, Any]:
        """Return ``csv.reader`` / ``csv.writer`` dialect keyword arguments for this dialect.

        :return: Dialect keyword dictionary for Python's ``csv`` module.
        :rtype: dict[str, Any]
        """
        if self.no_quoting:
            return {
                "delimiter": self.delimiter,
                "quotechar": None,
                "quoting": csv.QUOTE_NONE,
            }
        return {
            "delimiter": self.delimiter,
            "quotechar": self.quote,
            "escapechar": self.escape,
            "doublequote": self.escape is None,
            "quoting": QUOTE_STYLE_TO_CSV[QSV_DEFAULTS["quote_style"]],
        }


def _write_csv_row(
    cells: Sequence[str],
    dialect: HeaderDialect,
    *,
    quoting: int | None = None,
    lineterminator: str = "\n",
) -> str:
    """Format ``cells`` as a single CSV record string.

    :param cells: Cell values to serialize.
    :type cells: Sequence[str]
    :param dialect: Header serialization dialect.
    :type dialect: HeaderDialect
    :param quoting: Optional ``csv`` module quoting constant overriding ``dialect.csv_kwargs()``.
    :type quoting: int | None
    :param lineterminator: Trailing line terminator string.
    :type lineterminator: str
    :return: Serialized record string.
    :rtype: str
    """
    kwargs = dialect.csv_kwargs()
    if quoting is not None:
        kwargs["quoting"] = quoting
    buf = StringIO()
    writer = csv.writer(
        buf,
        **kwargs,
        lineterminator=lineterminator,
    )
    writer.writerow(cells)
    return buf.getvalue()


def serialize_header_line(
    headers: Sequence[str],
    dialect: HeaderDialect | None = None,
) -> bytes:
    """Serialize ``headers`` into a newline-terminated UTF-8 header record.

    When ``dialect.no_quoting`` is ``True``, writes ``headers`` with ``csv.QUOTE_NONE`` and ``quotechar=None``.

    :param headers: Ordered column header names.
    :type headers: Sequence[str]
    :param dialect: Dialect options controlling delimiter, quote, escape, no-quoting, and comment prefix.
    :type dialect: HeaderDialect | None
    :return: UTF-8 encoded header line.
    :rtype: bytes
    :raises ValueError: If ``headers`` is empty.
    :raises csv.Error: If ``headers`` cannot be serialized under ``dialect`` (such as an embedded delimiter or newline when ``dialect.no_quoting`` is ``True``).
    """
    if not headers:
        err_msg = "headers must not be empty"
        raise ValueError(err_msg)

    resolved = HeaderDialect() if dialect is None else dialect
    line = _write_csv_row(headers, resolved)
    encoded = line.encode()
    if resolved.comment_char is not None and not resolved.no_quoting:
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
            tail = _write_csv_row(headers[1:], resolved)
            return f"{first_cell}{resolved.delimiter}{tail}".encode()
    return encoded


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
    no_quoting: bool = Field(
        default=QSV_DEFAULTS["no_quoting"],
        alias="x-no-quoting",
        description="Disable quoting when reading the xsv file, treating quote and escape characters as ordinary data. Overrides x-quote and x-escape when true.",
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
