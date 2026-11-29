"""Model holding xsv parsing configuration."""

from enum import StrEnum
from typing import Annotated, Any, Final

from frozendict import frozendict
from pydantic import BaseModel, ConfigDict, Field, StringConstraints

NonEmptyStr = Annotated[str, StringConstraints(min_length=1)]
CharStr = Annotated[str, StringConstraints(min_length=1, max_length=1)]


class QuoteStyle(StrEnum):
    """Quoting style to use when writing xsv files."""

    all = "all"
    """Quote all fields."""

    necessary = "necessary"
    """Quotes fields only when necessary - when fields contain a quote, delimiter or record terminator. Quotes are also necessary when writing an empty record (which is indistinguishable from a record with one empty field)."""

    nonnumeric = "nonnumeric"
    """Quotes all fields that are non-numeric."""

    never = "never"
    """Never write quotes, even if the resulting XSV file is invalid."""


QSV_DEFAULTS: Final[frozendict[str, Any]] = frozendict(
    {
        "delimiter": ",",
        "comment": None,
        "quote": '"',
        "escape": None,
        "quote_style": QuoteStyle.necessary,
    }
)
"""Default values set by qsv."""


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
    has_headers: bool = Field(
        ...,
        alias="x-has-header",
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
        description="Regular expression capturing the strings that are used to represent NULL values.",
    )
    null_cols: list[NonEmptyStr] | None = Field(
        default=None,
        alias="x-null-cols",
        description="List of columns in which the null regex is applicable; if not supplied, it is assumed that all columns may contain the NULL value.",
        min_length=1,
    )
