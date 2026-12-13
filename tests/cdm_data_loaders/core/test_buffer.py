"""Tests for the page buffer in cdm_data_loaders.core.buffer."""

import json
from collections.abc import Iterator
from pathlib import Path
from types import SimpleNamespace
from typing import Any, Final

import dlt
import pyarrow as pa
import pytest
from pydantic import ValidationError

import cdm_data_loaders.core.buffer as buffer_module
from cdm_data_loaders.core.buffer import (
    DEFAULT_BUFFER_MAX_ITEMS,
    REJECTED_PYARROW_SCHEMA,
    DictBuffer,
    format_rejected_records,
    make_marked_page,
    make_rejected_row,
    make_rejected_table_result,
    resolve_destination_schema,
)
from cdm_data_loaders.core.fields import REJECTED_TABLE_NAME
from cdm_data_loaders.core.registry import ArrowSchemaRegistry

PEOPLE: Final = "people"
EMAILS: Final = "emails"
PEOPLE_SCHEMA: Final[pa.Schema] = pa.schema([pa.field("name", pa.string())])
EMAILS_SCHEMA: Final[pa.Schema] = pa.schema([pa.field("n", pa.int64())])

SCHEMA_MAP: Final[ArrowSchemaRegistry] = ArrowSchemaRegistry(
    registry={
        PEOPLE: PEOPLE_SCHEMA,
        EMAILS: EMAILS_SCHEMA,
        "widget": pa.schema([pa.field("n", pa.int64())]),
    }
)
PEOPLE_SCHEMA_MAP: Final[ArrowSchemaRegistry] = ArrowSchemaRegistry(registry={PEOPLE: PEOPLE_SCHEMA})


def name_row(n: int) -> dict[str, Any]:
    """Build a row dict matching the people schema."""
    return {"name": str(n)}


def number_row(n: int) -> dict[str, Any]:
    """Build a row dict matching the emails schema."""
    return {"n": n}


def tagged(pages: list[Any]) -> list[tuple[str, list[Any]]]:
    """Unwrap yielded pages into (table_name, rows) pairs."""
    expected_schemas = {REJECTED_TABLE_NAME: REJECTED_PYARROW_SCHEMA, **SCHEMA_MAP.registry}
    for page in pages:
        if isinstance(page.data, pa.Table):
            assert page.data.schema == expected_schemas[page.meta.table_name]

    return [
        (page.meta.table_name, page.data.to_pylist() if isinstance(page.data, pa.Table) else page.data)
        for page in pages
    ]


def arrow_tagged(pages: list[Any]) -> list[tuple[str, pa.Table]]:
    """Unwrap yielded pages into (table_name, pa.Table) pairs."""
    return [(page.meta.table_name, page.data) for page in pages]


def _make_buffer(
    *,
    max_items: int = DEFAULT_BUFFER_MAX_ITEMS,
    schema_map: ArrowSchemaRegistry | None = None,
) -> DictBuffer:
    """Instantiate DictBuffer with an optional custom schema_map."""
    if schema_map is None:
        return DictBuffer(max_items=max_items)
    return DictBuffer(max_items=max_items, schema_map=schema_map)


# public API and object instantiation


def test_buffer_module_pass_exposes_single_dict_buffer_api() -> None:
    """cdm_data_loaders.core.buffer exposes DictBuffer and removes separate Arrow* buffer classes/factories."""
    assert hasattr(buffer_module, "DictBuffer")
    assert not hasattr(buffer_module, "ArrowDictBuffer")
    assert not hasattr(buffer_module, "ArrowBufferCore")
    assert not hasattr(buffer_module, "create_dict_buffer")


def test_dict_buffer_pass_defaults_include_rejected_schema() -> None:
    """A basic DictBuffer requires no arguments, defaults max_items, and defaults schema_map to None."""
    buffer = DictBuffer()
    assert buffer.max_items == DEFAULT_BUFFER_MAX_ITEMS
    assert buffer.schema_map is None
    assert buffer.use_pyarrow is True


def test_dict_buffer_pass_use_pyarrow_false_emits_lists_of_dicts() -> None:
    """When use_pyarrow is False, DictBuffer emits list[dict] pages for both schematized tables and _rejected."""
    buffer = DictBuffer(max_items=2, schema_map=PEOPLE_SCHEMA_MAP, use_pyarrow=False)
    rejected_row = {
        "table_name": PEOPLE,
        "source_file": "people.csv",
        "line_no": 1,
        "raw_record": "bad",
        "error_detail": "failed validation",
    }

    assert list(buffer.add_item(PEOPLE, name_row(1))) == []
    flushed_people = list(buffer.add_item(PEOPLE, name_row(2)))
    assert len(flushed_people) == 1
    assert flushed_people[0].meta.table_name == PEOPLE
    assert isinstance(flushed_people[0].data, list)
    assert flushed_people[0].data == [name_row(1), name_row(2)]

    assert list(buffer.add_item(REJECTED_TABLE_NAME, rejected_row)) == []
    pages = {page.meta.table_name: page.data for page in buffer.flush()}
    assert isinstance(pages[REJECTED_TABLE_NAME], list)
    assert pages[REJECTED_TABLE_NAME] == [rejected_row]


def test_dict_buffer_pass_custom_schema_map_adds_arrow_schemas() -> None:
    """DictBuffer stores an ArrowSchemaRegistry in schema_map."""
    max_items = 5
    registry = ArrowSchemaRegistry(registry={PEOPLE: PEOPLE_SCHEMA})
    buffer = DictBuffer(
        max_items=max_items,
        schema_map=registry,
    )
    assert buffer.max_items == max_items
    assert buffer.schema_map == registry


@pytest.mark.parametrize(
    "schema_map",
    [None, PEOPLE_SCHEMA_MAP],
    ids=["default", "custom_schema_map"],
)
@pytest.mark.parametrize("max_items", [0, -1], ids=["zero", "negative"])
def test_dict_buffer_fail_non_positive_max_items_raises_error(
    max_items: int,
    schema_map: ArrowSchemaRegistry | None,
) -> None:
    """A non-positive max_items raises a pydantic ValidationError."""
    with pytest.raises(ValidationError, match="Input should be greater than 0"):
        _make_buffer(max_items=max_items, schema_map=schema_map)


def test_dict_buffer_fail_unrecognised_args_throw_error() -> None:
    """Unrecognised arguments raise a pydantic ValidationError."""
    with pytest.raises(ValidationError, match="Extra inputs are not permitted"):
        DictBuffer(_buffers="some buffery thing")  # pyright: ignore[reportCallIssue]


@pytest.mark.parametrize(
    ("args", "err_msg"),
    [
        ({"": PEOPLE_SCHEMA}, "String should have at least 1 character"),
        ({"foo": "bar"}, "Input should be an instance of Schema"),
        ({"pop": PEOPLE_SCHEMA, "pip": {"this": "that"}}, "Input should be an instance of Schema"),
    ],
)
def test_dict_buffer_fail_invalid_schema_map(args: Any, err_msg: str) -> None:  # noqa: ANN401
    """DictBuffer raises a ValidationError on invalid schema_map."""
    with pytest.raises(ValidationError, match=err_msg):
        DictBuffer(schema_map=ArrowSchemaRegistry(registry=args))


def test_dict_buffer_pass_accepts_empty_schemas() -> None:
    """DictBuffer accepts an empty pyarrow.Schema in schema_map."""
    registry = ArrowSchemaRegistry(registry={"pip": pa.schema([])})
    buffer = DictBuffer(schema_map=registry)
    assert isinstance(buffer, DictBuffer)
    assert buffer.schema_map == registry
    assert buffer.schema_map.registry["pip"] == pa.schema([])


# buffer functions


@pytest.mark.parametrize("schema_map", [None, SCHEMA_MAP], ids=["unschematized", "with_schema_map"])
def test_dict_buffer_add_item_pass_yields_page_at_max_items(
    schema_map: ArrowSchemaRegistry | None,
) -> None:
    """A single item addition yields a page when max_items is reached."""
    buffer = _make_buffer(max_items=3, schema_map=schema_map)

    assert list(buffer.add_item(PEOPLE, name_row(1))) == []
    assert list(buffer.add_item(PEOPLE, name_row(2))) == []

    pages = list(buffer.add_item(PEOPLE, name_row(3)))
    assert len(pages) == 1
    assert tagged(pages) == [(PEOPLE, [name_row(1), name_row(2), name_row(3)])]

    assert list(buffer.flush()) == []


@pytest.mark.parametrize("schema_map", [None, SCHEMA_MAP], ids=["unschematized", "with_schema_map"])
def test_dict_buffer_core_item_pass_routes_to_different_tables(
    schema_map: ArrowSchemaRegistry | None,
) -> None:
    """add_item correctly separates rows into different table buffers."""
    buffer = _make_buffer(max_items=2, schema_map=schema_map)

    assert list(buffer.add_item(PEOPLE, name_row(1))) == []
    assert list(buffer.add_item(EMAILS, number_row(1))) == []

    pages_people = list(buffer.add_item(PEOPLE, name_row(2)))
    assert tagged(pages_people) == [(PEOPLE, [name_row(1), name_row(2)])]

    pages_emails = list(buffer.add_item(EMAILS, number_row(2)))
    assert tagged(pages_emails) == [(EMAILS, [number_row(1), number_row(2)])]


def test_dict_buffer_pass_flush_yields_arrow_tables_for_schematized_tables() -> None:
    """flush() yields pa.Tables for tables with Arrow schemas and empties the buffers."""
    buffer = _make_buffer(max_items=10, schema_map=SCHEMA_MAP)
    list(buffer.add_items({PEOPLE: [name_row(1)], EMAILS: [number_row(2)]}))

    people_page, email_page = arrow_tagged(list(buffer.flush()))
    assert people_page == (
        PEOPLE,
        pa.Table.from_pylist([name_row(1)], schema=SCHEMA_MAP.registry[PEOPLE]),
    )
    assert email_page == (
        EMAILS,
        pa.Table.from_pylist([number_row(2)], schema=SCHEMA_MAP.registry[EMAILS]),
    )
    assert list(buffer.flush()) == []


@pytest.mark.parametrize("schema_map", [None, SCHEMA_MAP], ids=["unschematized", "with_schema_map"])
def test_dict_buffer_pass_rows_accumulate_until_max_items(
    schema_map: ArrowSchemaRegistry | None,
) -> None:
    """No pages are yielded while every table's buffer is below max_items."""
    buffer = _make_buffer(max_items=5, schema_map=schema_map)

    assert list(buffer.add_items({PEOPLE: [name_row(1), name_row(2)], EMAILS: [number_row(3)]})) == []


@pytest.mark.parametrize("schema_map", [None, SCHEMA_MAP], ids=["unschematized", "with_schema_map"])
def test_dict_buffer_pass_full_table_yields_page_and_empties(
    schema_map: ArrowSchemaRegistry | None,
) -> None:
    """A table reaching max_items yields its rows as one page and the buffer resets."""
    buffer = _make_buffer(max_items=2, schema_map=schema_map)

    first = tagged(list(buffer.add_items({PEOPLE: [name_row(1), name_row(2)]})))
    assert first == [(PEOPLE, [name_row(1), name_row(2)])]

    assert list(buffer.add_items({PEOPLE: [name_row(3)]})) == []

    second = tagged(list(buffer.add_items({PEOPLE: [name_row(4)]})))
    assert second == [(PEOPLE, [name_row(3), name_row(4)])]
    assert list(buffer.add_items({PEOPLE: [name_row(5)]})) == []


@pytest.mark.parametrize("schema_map", [None, SCHEMA_MAP], ids=["unschematized", "with_schema_map"])
def test_dict_buffer_pass_flush_yields_remaining_rows(
    schema_map: ArrowSchemaRegistry | None,
) -> None:
    """flush() yields the rows still held per table and empties the buffers."""
    buffer = _make_buffer(max_items=10, schema_map=schema_map)
    list(buffer.add_items({PEOPLE: [name_row(1)], EMAILS: [number_row(2)]}))

    assert tagged(list(buffer.flush())) == [(PEOPLE, [name_row(1)]), (EMAILS, [number_row(2)])]
    assert list(buffer.flush()) == []


@pytest.mark.parametrize("schema_map", [None, SCHEMA_MAP], ids=["unschematized", "with_schema_map"])
def test_dict_buffer_pass_empty_table_rows_are_ignored(
    schema_map: ArrowSchemaRegistry | None,
) -> None:
    """Empty row lists contribute nothing and yield no pages."""
    buffer = _make_buffer(max_items=1, schema_map=schema_map)

    assert list(buffer.add_items({PEOPLE: []})) == []
    assert list(buffer.flush()) == []


def test_dict_buffer_pass_unknown_table_is_emitted_as_is() -> None:
    """A table without an Arrow schema (whether or not other tables have schemas) is emitted as a list of dicts."""
    buffer = _make_buffer(max_items=10, schema_map=PEOPLE_SCHEMA_MAP)

    assert list(buffer.add_items({PEOPLE: [name_row(1)], "surprise": [{"wtf?": "boo!"}]})) == []
    pages = {page.meta.table_name: page.data for page in buffer.flush()}

    assert isinstance(pages[PEOPLE], pa.Table)
    assert pages[PEOPLE] == pa.Table.from_pylist([name_row(1)], schema=PEOPLE_SCHEMA)
    assert pages["surprise"] == [{"wtf?": "boo!"}]


def test_dict_buffer_pass_rejected_table_always_uses_pyarrow_schema() -> None:
    """Even a basic DictBuffer without custom schemas emits _rejected pages as pa.Table with REJECTED_PYARROW_SCHEMA."""
    buffer = DictBuffer(max_items=10)
    rejected_row = {
        "table_name": PEOPLE,
        "source_file": "people.csv",
        "line_no": None,
        "raw_record": None,
        "error_detail": "failed validation",
    }

    assert list(buffer.add_item(PEOPLE, name_row(1))) == []
    assert list(buffer.add_item(REJECTED_TABLE_NAME, rejected_row)) == []
    pages = {page.meta.table_name: page.data for page in buffer.flush()}

    assert pages[PEOPLE] == [name_row(1)]
    assert isinstance(pages[REJECTED_TABLE_NAME], pa.Table)
    assert pages[REJECTED_TABLE_NAME].schema == REJECTED_PYARROW_SCHEMA
    assert pages[REJECTED_TABLE_NAME].to_pylist() == [rejected_row]


@pytest.mark.parametrize("schema_map", [None, SCHEMA_MAP], ids=["unschematized", "with_schema_map"])
def test_dict_buffer_pass_multiple_tables_page_independently(
    schema_map: ArrowSchemaRegistry | None,
) -> None:
    """Each table pages on its own count; a full table does not flush other tables."""
    buffer = _make_buffer(max_items=2, schema_map=schema_map)
    first = tagged(list(buffer.add_items({PEOPLE: [name_row(1), name_row(2)], EMAILS: [number_row(3)]})))
    assert first == [(PEOPLE, [name_row(1), name_row(2)])]

    second = tagged(list(buffer.add_items({PEOPLE: [name_row(4)], EMAILS: [number_row(5)]})))
    assert second == [(EMAILS, [number_row(3), number_row(5)])]

    assert tagged(list(buffer.flush())) == [(PEOPLE, [name_row(4)])]
    assert list(buffer.flush()) == []


@pytest.mark.parametrize("schema_map", [None, PEOPLE_SCHEMA_MAP], ids=["unschematized", "with_schema_map"])
def test_dict_buffer_pass_buffer_scope_is_call_local(
    schema_map: ArrowSchemaRegistry | None,
) -> None:
    """A dict buffer created inside one transformer call yields every row added to it."""
    max_items = 3
    buffer = _make_buffer(max_items=max_items, schema_map=schema_map)
    emitted: list[Any] = []
    for n in range(10):
        emitted.extend(buffer.add_item(PEOPLE, name_row(n)))
    emitted.extend(buffer.flush())

    values = [page.data for page in emitted]
    if schema_map is not None:
        assert [value for table in values for value in table.column("name").to_pylist()] == [str(n) for n in range(10)]
        assert [table.num_rows for table in values] == [3, 3, 3, 1]
    else:
        assert [value for table in values for value in table] == [{"name": str(n)} for n in range(10)]
        assert [len(row) for row in values] == [3, 3, 3, 1]


class _NaiveSharedBuffer:
    """Recreates the unsafe pattern rejected during research.

    One mutable buffer instance is shared across every transformer call, with the
    check-then-append-then-replace sequence split across call boundaries. When dlt
    runs a parallelized transformer, calls execute concurrently in worker threads:
    two calls interleave their read of `self.rows` and the later append replaces the
    list captured by the earlier call, silently dropping that call's row.
    """

    def __init__(self, max_items: int) -> None:
        self.rows: list[dict[str, int]] = []
        self.max_items = max_items

    def add(self, item: dict[str, int]) -> list[dict[str, int]]:
        if len(self.rows) >= self.max_items:
            page = self.rows
            self.rows = []
            return page
        self.rows.append(item)
        return []


def _run_naive_shared_buffer_transformer(total: int, max_items: int) -> list[int]:
    """Run a parallelized transformer over one shared _NaiveSharedBuffer. Return emitted values."""
    buffer = _NaiveSharedBuffer(max_items)

    @dlt.transformer(parallelized=True)
    def naive(item: int) -> Iterator[int]:
        return iter(row["v"] for row in buffer.add({"v": item}))

    @dlt.resource
    def source() -> Iterator[int]:
        yield from range(total)

    return [o["v"] for o in (source() | naive) if isinstance(o, dict)]


def _run_page_per_call_transformer(total: int, max_items: int, chunk_size: int) -> list[int]:
    """Run the shipped page-per-call pattern under a parallelized transformer. Return emitted values."""

    @dlt.transformer(parallelized=True)
    def safe(page: list[int]) -> Iterator[dict[str, int]]:
        buffer = DictBuffer(max_items=max_items)
        for item in page:
            yield from buffer.add_item("safe_table", {"v": item})  # pyright: ignore[reportReturnType]
        yield from buffer.flush()  # pyright: ignore[reportReturnType]

    @dlt.resource
    def source() -> Iterator[list[int]]:
        for start in range(0, total, chunk_size):
            yield list(range(start, min(start + chunk_size, total)))

    return [o["v"] for o in (source() | safe) if isinstance(o, dict)]


def test_naive_shared_buffer_fail_loses_rows_under_parallelized_transformer() -> None:
    """Recreates the research race: a buffer shared across parallelized transformer calls loses rows.

    dlt submits each transformer call to a thread pool; the calls interleave their
    check-then-append-then-replace sequences on the shared buffer, so rows vanish.
    """
    total = 50
    values = _run_naive_shared_buffer_transformer(total=total, max_items=5)

    assert len(values) < total, "race did not trigger; increase total or retry"
    assert sorted(values) != list(range(total))


def test_dict_buffer_pass_loses_nothing_under_parallelized_transformer() -> None:
    """The shipped pattern buffers inside one transformer call, so no rows are lost.

    The buffer is created per call and dies with the call: no state is shared across
    the worker threads dlt uses for a parallelized transformer.
    """
    total = 50
    values = _run_page_per_call_transformer(total=total, max_items=5, chunk_size=7)

    assert sorted(values) == list(range(total))


@pytest.mark.parametrize(
    ("table_name", "schema_map", "expected_schema"),
    [
        pytest.param(REJECTED_TABLE_NAME, None, REJECTED_PYARROW_SCHEMA, id="rejected-without-schema-map"),
        pytest.param(REJECTED_TABLE_NAME, PEOPLE_SCHEMA_MAP, REJECTED_PYARROW_SCHEMA, id="rejected-with-schema-map"),
        pytest.param(PEOPLE, PEOPLE_SCHEMA_MAP, PEOPLE_SCHEMA, id="mapped-table"),
        pytest.param("unmapped", PEOPLE_SCHEMA_MAP, None, id="unmapped-table"),
        pytest.param(PEOPLE, None, None, id="none-schema-map"),
    ],
)
def test_resolve_destination_schema_resolves_rejected_and_mapped_tables(
    table_name: str,
    schema_map: ArrowSchemaRegistry | None,
    expected_schema: pa.Schema | None,
) -> None:
    """resolve_destination_schema returns REJECTED_PYARROW_SCHEMA for _rejected and looks up other tables."""
    assert resolve_destination_schema(table_name, schema_map) == expected_schema


@pytest.mark.parametrize(
    "use_pyarrow",
    [
        pytest.param(None, id="default-pyarrow-page"),
        pytest.param(True, id="pyarrow-page"),
        pytest.param(False, id="dict-list-page"),
    ],
)
def test_format_rejected_records_formats_pyarrow_and_dict_pages(use_pyarrow: bool | None) -> None:
    """format_rejected_records wraps rejected rows with _rejected table metadata as PyArrow or list pages."""
    rows = [
        make_rejected_row("people", "bad row", source_file="people.csv", line_no=2, raw_record="x"),
    ]
    item = (
        format_rejected_records(rows) if use_pyarrow is None else format_rejected_records(rows, use_pyarrow=use_pyarrow)
    )

    assert item.meta.table_name == REJECTED_TABLE_NAME
    if use_pyarrow is False:
        assert item.data == rows
    else:
        assert isinstance(item.data, pa.Table)
        assert item.data.schema.equals(REJECTED_PYARROW_SCHEMA)
        assert item.data.to_pylist() == rows


def test_make_rejected_table_result_serializes_non_json_values() -> None:
    """make_rejected_table_result serializes non-JSON values via str and wraps the row under _rejected."""
    expected_line_no = 42
    result = make_rejected_table_result(
        "people",
        {"p": Path("a.txt")},
        "bad",
        source_file="f.jsonl",
        line_no=expected_line_no,
    )

    assert result == {
        REJECTED_TABLE_NAME: [
            {
                "table_name": "people",
                "source_file": "f.jsonl",
                "line_no": expected_line_no,
                "raw_record": json.dumps({"p": "a.txt"}),
                "error_detail": "bad",
            }
        ]
    }


def test_dict_buffer_from_settings_preserves_subclass_and_defaults() -> None:
    """DictBuffer.from_settings instantiates the subclass and defaults missing optional settings."""

    class _SubDictBuffer(DictBuffer):
        pass

    expected_max_items = 5
    minimal_settings = SimpleNamespace(buffer_size=expected_max_items)
    sub_buf = _SubDictBuffer.from_settings(minimal_settings)  # type: ignore[arg-type]

    assert isinstance(sub_buf, _SubDictBuffer)
    assert sub_buf.max_items == expected_max_items
    assert sub_buf.schema_map is None
    assert sub_buf.use_pyarrow is True


@pytest.mark.parametrize(
    ("table_name", "use_pyarrow", "expect_arrow"),
    [
        pytest.param(PEOPLE, True, True, id="mapped-pyarrow"),
        pytest.param(PEOPLE, False, False, id="mapped-jsonl"),
        pytest.param("unmapped", True, False, id="unmapped-pyarrow"),
        pytest.param(REJECTED_TABLE_NAME, True, True, id="rejected-pyarrow"),
    ],
)
def test_make_marked_page_formats_and_tags(
    table_name: str,
    use_pyarrow: bool,
    expect_arrow: bool,
) -> None:
    """make_marked_page builds Arrow tables when schematized in PyArrow mode and attaches table metadata."""
    rows = [make_rejected_row("people", "err")] if table_name == REJECTED_TABLE_NAME else [name_row(1)]
    item = make_marked_page(table_name, rows, schema_map=PEOPLE_SCHEMA_MAP, use_pyarrow=use_pyarrow)
    assert item.meta.table_name == table_name
    if expect_arrow:
        assert isinstance(item.data, pa.Table)
        assert item.data.to_pylist() == rows
    else:
        assert item.data == rows
