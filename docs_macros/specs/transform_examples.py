"""Serialize PyArrow fixtures into deterministic before-and-after documentation blocks."""

import json
from functools import partial

import pyarrow as pa

from cdm_data_loaders.utils.json_utils import json_default_scalar
from docs_macros.formatting import CodeBlockContext


def table_schema_block(table: pa.Table, *, title: str) -> CodeBlockContext:
    """Render an Arrow schema as a text code block.

    :param table: Table whose schema should be displayed.
    :type table: pa.Table
    :param title: Code block title.
    :type title: str
    :return: Schema code block.
    :rtype: CodeBlockContext
    """
    return CodeBlockContext(content=str(table.schema), lang="text", title=title)


def table_rows_block(table: pa.Table, *, title: str) -> CodeBlockContext:
    """Serialize table rows to stable JSON with Base64 binary values.

    :param table: Table whose rows should be displayed.
    :type table: pa.Table
    :param title: Code block title.
    :type title: str
    :return: JSON row code block.
    :rtype: CodeBlockContext
    """
    scalar_default = partial(json_default_scalar, bytes_encoding="base64")
    content = json.dumps(table.to_pylist(), default=scalar_default, indent=2, sort_keys=True)
    return CodeBlockContext(content=content, lang="json", title=title)
