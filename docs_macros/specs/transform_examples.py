"""Serialize PyArrow fixtures into deterministic before-and-after documentation blocks."""

import json
from functools import partial

import pyarrow as pa

from cdm_data_loaders.utils.json_utils import json_default_scalar
from docs_macros.formatting import CodeBlockContext


def table_schema_block(table: pa.Table, *, title: str) -> CodeBlockContext:
    """Render an Arrow schema as a text code block.

    :param pa.Table table: Table whose schema should be displayed.
    :param str title: Code block title.
    :return CodeBlockContext: Schema code block.
    """
    return CodeBlockContext(content=str(table.schema), lang="text", title=title)


def table_rows_block(table: pa.Table, *, title: str) -> CodeBlockContext:
    """Serialize table rows to stable JSON with Base64 binary values.

    :param pa.Table table: Table whose rows should be displayed.
    :param str title: Code block title.
    :return CodeBlockContext: JSON row code block.
    """
    scalar_default = partial(json_default_scalar, bytes_encoding="base64")
    content = json.dumps(table.to_pylist(), default=scalar_default, indent=2, sort_keys=True)
    return CodeBlockContext(content=content, lang="json", title=title)
