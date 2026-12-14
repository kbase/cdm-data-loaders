"""Shared input and expected-output tables for the PyArrow transform specifications."""

from datetime import date
from typing import Final

import pyarrow as pa

from cdm_data_loaders.core.transforms.pyarrow_transforms import (
    NullSentinelOptions,
    PreferredPrefixOptions,
    PrefixOptions,
    RegexParseOptions,
    RegexReplaceOptions,
    ToBooleanOptions,
    iso_date,
    null_sentinel,
    preferred_prefix,
    prefix_column,
    regex_parse,
    regex_replace,
    split_column_to_list,
    to_boolean,
)

OPTION_CLASSES: Final = {
    "prefix_column": PrefixOptions,
    "preferred_prefix": PreferredPrefixOptions,
    "regex_replace": RegexReplaceOptions,
    "regex_parse": RegexParseOptions,
    "to_boolean": ToBooleanOptions,
    "null_sentinel": NullSentinelOptions,
}
TRANSFORMS: Final = {
    "prefix_column": prefix_column,
    "preferred_prefix": preferred_prefix,
    "regex_replace": regex_replace,
    "regex_parse": regex_parse,
    "iso_date": iso_date,
    "to_boolean": to_boolean,
    "null_sentinel": null_sentinel,
    "split_column_to_list": split_column_to_list,
}
PARAM_VALUES: Final = {
    "nested_parse_schema": pa.schema([pa.field("name", pa.string()), pa.field("percent", pa.float64())]),
    "invalid_parse_schema": pa.schema([pa.field("items", pa.list_(pa.string()))]),
    "prefix_options_default": PrefixOptions(),
    "prefix_options_false_false": PrefixOptions(preserve_empty=False, allow_integer=False),
    "prefix_options_false_true": PrefixOptions(preserve_empty=False, allow_integer=True),
    "prefix_options_true_false": PrefixOptions(preserve_empty=True, allow_integer=False),
    "prefix_options_true_true": PrefixOptions(preserve_empty=True, allow_integer=True),
    "preferred_prefix_options_default": PreferredPrefixOptions(),
    "preferred_prefix_options_false_false": PreferredPrefixOptions(preserve_empty=False, allow_integer=False),
    "preferred_prefix_options_false_true": PreferredPrefixOptions(preserve_empty=False, allow_integer=True),
    "preferred_prefix_options_true_false": PreferredPrefixOptions(preserve_empty=True, allow_integer=False),
    "preferred_prefix_options_true_true": PreferredPrefixOptions(preserve_empty=True, allow_integer=True),
}


def table_of(values: list[object], dtype: pa.DataType, *, nullable: bool = True) -> pa.Table:
    """Construct a one-column table with schema and field metadata.

    :param list[object] values: Python values for the ``col`` column.
    :param pa.DataType dtype: Arrow column type.
    :param bool nullable: Whether the column field accepts nulls.
    :return pa.Table: One-column Arrow table.
    """
    schema = pa.schema(
        [pa.field("col", dtype, nullable=nullable, metadata={"source": "spec"})],
        metadata={"dataset": "pyarrow-transforms"},
    )
    return pa.Table.from_arrays([pa.array(values, type=dtype)], schema=schema)


def nested_table(dtype: pa.DataType, values: list[object]) -> pa.Table:
    """Construct a table with a nested ``payload.value`` target and an unchanged sibling.

    :param pa.DataType dtype: Type of the nested target field.
    :param list[object] values: Values for the nested target field.
    :return pa.Table: Nested Arrow table with schema metadata.
    """
    payload_type = pa.struct(
        [
            pa.field("value", dtype, metadata={"source": "nested-spec"}),
            pa.field("sibling", pa.int32(), nullable=False),
        ],
    )
    schema = pa.schema([pa.field("payload", payload_type)], metadata={"dataset": "nested-transforms"})
    payload = pa.array(
        [{"value": value, "sibling": index} for index, value in enumerate(values)],
        type=payload_type,
    )
    return pa.Table.from_arrays([payload], schema=schema)


def list_struct_table() -> pa.Table:
    """Construct a list-of-struct table for nested parsing and chained transforms.

    :return pa.Table: Table containing ``hits.raw_taxa`` string fields.
    """
    hit_type = pa.struct(
        [
            pa.field("raw_taxa", pa.string()),
            pa.field("rank", pa.string(), nullable=False),
        ],
    )
    return pa.Table.from_arrays(
        [
            pa.array(
                [
                    [{"raw_taxa": "g__Nitrososphaera 91.07%, g__TA-21 1.79%", "rank": "genus"}],
                    None,
                ],
                type=pa.list_(hit_type),
            ),
        ],
        names=["hits"],
    )


def map_table(*, keys_sorted: bool = True) -> pa.Table:
    """Construct a sorted string-to-string map table.

    :param bool keys_sorted: Whether the input map declares sorted keys.
    :return pa.Table: One-column map table.
    """
    return table_of(
        [[("a", "x_1"), ("b", None)], None],
        pa.map_(pa.string(), pa.string(), keys_sorted=keys_sorted),
    )


def map_key_table() -> pa.Table:
    """Construct a map whose keys are transform targets.

    :return pa.Table: One-column sorted map table.
    """
    return table_of([[("x_1", "first"), ("y_2", "second")]], pa.map_(pa.string(), pa.string(), keys_sorted=True))


def non_nullable_table() -> pa.Table:
    """Construct a non-nullable string target for null-sentinel rejection.

    :return pa.Table: One-column non-nullable table.
    """
    return table_of(["N/A", "value"], pa.string(), nullable=False)


def chunked_table() -> pa.Table:
    """Construct a two-chunk string table.

    :return pa.Table: One-column chunked Arrow table.
    """
    schema = pa.schema([pa.field("col", pa.string())], metadata={"dataset": "chunked"})
    values = pa.chunked_array([["2024-02-29", None], ["2026-11-30"]], type=pa.string())
    return pa.Table.from_arrays([values], schema=schema)


def zero_chunk_table() -> pa.Table:
    """Construct a string column with no chunks.

    :return pa.Table: Empty one-column Arrow table.
    """
    return pa.Table.from_arrays(
        [pa.chunked_array([], type=pa.string())],
        schema=pa.schema([pa.field("col", pa.string())]),
    )


def sliced_list_view_table() -> pa.Table:
    """Construct a sliced list-view array with an offset.

    :return pa.Table: One-column sliced list-view table.
    """
    values = pa.array([["2020-01-01"], None, ["2024-02-29"]], type=pa.list_view(pa.string())).slice(1, 2)
    return pa.Table.from_arrays([values], names=["col"])


def dotted_column_table() -> pa.Table:
    """Construct a table whose column name contains a literal dot.

    :return pa.Table: One-column table named ``col.with.dots``.
    """
    return pa.Table.from_arrays([pa.array(["x_1", None], type=pa.string())], names=["col.with.dots"])


INPUTS: Final = {
    "string": table_of(["x_1", None, "", "y_2"], pa.string()),
    "large_string": table_of(["x_1", None], pa.large_string()),
    "string_view": table_of(["x_1", None], pa.string_view()),
    "int8": table_of([1, None, -2], pa.int8()),
    "uint32": table_of([1, None, 20], pa.uint32()),
    "float64": table_of([1.5, None], pa.float64()),
    "boolean": table_of([True, False, None], pa.bool_()),
    "binary": table_of([b"x", None], pa.binary()),
    "date32": table_of([date(2024, 2, 29), None], pa.date32()),
    "null": table_of([None], pa.null()),
    "dictionary": table_of(["x_1", None], pa.dictionary(pa.int8(), pa.string())),
    "list_string": table_of([["x_1", None], None, [], ["y_2"]], pa.list_(pa.string())),
    "large_list_string": table_of([["x_1"], None], pa.large_list(pa.string())),
    "fixed_size_list_string": table_of([["x_1", "y_2"], None], pa.list_(pa.string(), 2)),
    "list_view_string": table_of([["x_1"], None, []], pa.list_view(pa.string())),
    "large_list_view_string": table_of([["x_1"], None], pa.large_list_view(pa.string())),
    "nested_list_string": table_of([[["x_1"], None], None], pa.list_(pa.list_(pa.string()))),
    "list_int64": table_of([[1, None], None], pa.list_(pa.int64())),
    "struct_string": nested_table(pa.string(), ["x_1", None]),
    "struct_int64": nested_table(pa.int64(), [1, None]),
    "struct_list_string": nested_table(pa.list_(pa.string()), [["x_1", None], None]),
    "struct_delimited": nested_table(pa.string(), ["a;b", "", None, "single"]),
    "list_struct": list_struct_table(),
    "map": map_table(),
    "map_key": map_key_table(),
    "non_nullable": non_nullable_table(),
    "chunked": chunked_table(),
    "zero_chunk": zero_chunk_table(),
    "sliced_list_view": sliced_list_view_table(),
    "dotted": dotted_column_table(),
    "boolean_tokens": table_of([" Yes ", "f", "", None, "0"], pa.string()),
    "custom_boolean_tokens": table_of(["reference", "other", None], pa.string()),
    "invalid_boolean": table_of(["maybe"], pa.string()),
    "overlapping_boolean": table_of(["yes"], pa.string()),
    "sentinel_tokens": table_of([" N/A ", "none", "keep", None], pa.string()),
    "custom_sentinels": table_of(["missing", "Missing", " missing "], pa.string()),
    "dates": table_of(["2024-02-29", None, "0001-01-01"], pa.string()),
    "dates_large": table_of(["2024-02-29", None, "0001-01-01"], pa.large_string()),
    "dates_view": table_of(["2024-02-29", None, "0001-01-01"], pa.string_view()),
    "list_dates": table_of([["2024-02-29", None], None], pa.list_(pa.string())),
    "struct_dates": nested_table(pa.string(), ["2024-02-29", None]),
    "list_boolean": table_of([["yes", None], None, ["no"]], pa.list_(pa.string())),
    "struct_boolean": nested_table(pa.string(), ["yes", "no"]),
    "list_sentinel": table_of([["N/A", "keep"], None], pa.list_(pa.string())),
    "struct_sentinel": nested_table(pa.string(), ["N/A", None]),
    "invalid_date": table_of(["2026-02-29"], pa.string()),
    "delimited": table_of(["a;b", "", None, "single"], pa.string()),
    "delimited_blank_items": table_of([";a;;b;  ; \t ", "", ";", None], pa.string()),
    "delimited_large": table_of(["a;b", None], pa.large_string()),
    "delimited_view": table_of(["a;b", None], pa.string_view()),
    "regex_parse_list": table_of(
        [["a:1", "bad", None], None, [], ["b:2"]],
        pa.list_(pa.string()),
    ),
}

EXPECTED: Final = {
    "string_identity": INPUTS["string"],
    "string_prefix": table_of(["taxon:x_1", None, "taxon:", "taxon:y_2"], pa.string()),
    "string_prefix_preserve_empty": table_of(["taxon:x_1", None, "", "taxon:y_2"], pa.string()),
    "string_prefix_int8": table_of(["taxon:1", None, "taxon:-2"], pa.string()),
    "string_prefix_large": table_of(["taxon:x_1", None], pa.large_string()),
    "string_prefix_view": table_of(["taxon:x_1", None], pa.string_view()),
    "string_prefix_list": table_of(
        [["taxon:x_1", None], None, [], ["taxon:y_2"]],
        pa.list_(pa.string()),
    ),
    "prefix_string": table_of(["pubmed:x_1", None, "", "pubmed:y_2"], pa.string()),
    "prefix_string_include_empty": table_of(["pubmed:x_1", None, "pubmed:", "pubmed:y_2"], pa.string()),
    "prefix_large_string": table_of(["pubmed:x_1", None], pa.large_string()),
    "prefix_string_view": table_of(["pubmed:x_1", None], pa.string_view()),
    "prefix_int8": table_of(["pubmed:1", None, "pubmed:-2"], pa.string()),
    "prefix_uint32": table_of(["pubmed:1", None, "pubmed:20"], pa.string()),
    "prefix_list": table_of(
        [["pubmed:x_1", None], None, [], ["pubmed:y_2"]],
        pa.list_(pa.string()),
    ),
    "prefix_large_list": table_of([["pubmed:x_1"], None], pa.large_list(pa.string())),
    "prefix_fixed_list": table_of(
        [["pubmed:x_1", "pubmed:y_2"], None],
        pa.list_(pa.string(), 2),
    ),
    "prefix_list_view": table_of([["pubmed:x_1"], None, []], pa.list_view(pa.string())),
    "prefix_large_list_view": table_of([["pubmed:x_1"], None], pa.large_list_view(pa.string())),
    "prefix_nested_list": table_of(
        [[["pubmed:x_1"], None], None],
        pa.list_(pa.list_(pa.string())),
    ),
    "prefix_list_int": table_of([["pubmed:1", None], None], pa.list_(pa.string())),
    "regex_string": table_of(["a_1", None, "", "y_2"], pa.string()),
    "regex_large_string": table_of(["a_1", None], pa.large_string()),
    "regex_string_view": table_of(["a_1", None], pa.string_view()),
    "regex_limited": table_of(["a_1", None, "", "a_2"], pa.string()),
    "regex_list": table_of([["a_1", None], None, [], ["y_2"]], pa.list_(pa.string())),
    "regex_map": map_table(keys_sorted=True),
    "regex_map_key": table_of(
        [[("a_1", "first"), ("a_2", "second")]],
        pa.map_(pa.string(), pa.string()),
    ),
    "dates": table_of([date(2024, 2, 29), None, date(1, 1, 1)], pa.date32()),
    "date_list": table_of([[date(2024, 2, 29), None], None], pa.list_(pa.date32())),
    "boolean": table_of([True, False, None, None, False], pa.bool_()),
    "boolean_identity": INPUTS["boolean"],
    "custom_boolean": table_of([True, False, None], pa.bool_()),
    "boolean_pair": table_of([True, False], pa.bool_()),
    "boolean_list": table_of([[True, None], None, [False]], pa.list_(pa.bool_())),
    "sentinel": table_of([None, None, "keep", None], pa.string()),
    "sentinel_list": table_of([[None, "keep"], None], pa.list_(pa.string())),
    "custom_sentinel": table_of([None, "Missing", " missing "], pa.string()),
    "split": pa.Table.from_arrays(
        [
            pa.array(["a;b", "", None, "single"], type=pa.string()),
            pa.array([["a", "b"], [], None, ["single"]], type=pa.list_(pa.string())),
        ],
        schema=pa.schema(
            [
                pa.field("col", pa.string(), metadata={"source": "spec"}),
                pa.field("parts", pa.list_(pa.string())),
            ],
            metadata={"dataset": "pyarrow-transforms"},
        ),
    ),
    "split_values": table_of([["a", "b"], [], None, ["single"]], pa.list_(pa.string())),
    "split_blank_items": pa.Table.from_arrays(
        [
            INPUTS["delimited_blank_items"].column("col"),
            pa.array([["a", "b"], [], [], None], type=pa.list_(pa.string())),
        ],
        schema=pa.schema(
            [
                INPUTS["delimited_blank_items"].schema.field("col"),
                pa.field("parts", pa.list_(pa.string())),
            ],
            metadata=INPUTS["delimited_blank_items"].schema.metadata,
        ),
    ),
    "split_large": pa.Table.from_arrays(
        [
            pa.array(["a;b", None], type=pa.large_string()),
            pa.array([["a", "b"], None], type=pa.list_(pa.large_string())),
        ],
        schema=pa.schema(
            [
                pa.field("col", pa.large_string(), metadata={"source": "spec"}),
                pa.field("parts", pa.list_(pa.large_string())),
            ],
            metadata={"dataset": "pyarrow-transforms"},
        ),
    ),
    "split_view": pa.Table.from_arrays(
        [
            pa.array(["a;b", None], type=pa.string_view()),
            pa.array([["a", "b"], None], type=pa.list_(pa.string_view())),
        ],
        schema=pa.schema(
            [
                pa.field("col", pa.string_view(), metadata={"source": "spec"}),
                pa.field("parts", pa.list_(pa.string_view())),
            ],
            metadata={"dataset": "pyarrow-transforms"},
        ),
    ),
    "chunked_dates": pa.Table.from_arrays(
        [pa.chunked_array([[date(2024, 2, 29), None], [date(2026, 11, 30)]], type=pa.date32())],
        schema=pa.schema([pa.field("col", pa.date32())], metadata={"dataset": "chunked"}),
    ),
    "zero_chunk_dates": pa.Table.from_arrays(
        [pa.chunked_array([], type=pa.date32())],
        schema=pa.schema([pa.field("col", pa.date32())]),
    ),
    "sliced_list_view_dates": pa.Table.from_arrays(
        [
            pa.array(
                [None, [date(2024, 2, 29)]],
                type=pa.list_view(pa.date32()),
            ),
        ],
        names=["col"],
    ),
    "dotted_regex": pa.Table.from_arrays(
        [pa.array(["a_1", None], type=pa.string())],
        names=["col.with.dots"],
    ),
}

EXPECTED["regex_map"] = table_of(
    [[("a", "a_1"), ("b", None)], None],
    pa.map_(pa.string(), pa.string(), keys_sorted=True),
)
EXPECTED["regex_map_key"] = table_of(
    [[("a_1", "first"), ("a_2", "second")]],
    pa.map_(pa.string(), pa.string(), keys_sorted=False),
)


EXPECTED["regex_parse_list"] = table_of(
    [[{"name": "a", "percent": 1.0}, None, None], None, [], [{"name": "b", "percent": 2.0}]],
    pa.list_(pa.struct([pa.field("name", pa.string()), pa.field("percent", pa.float64())])),
)
EXPECTED["regex_output"] = INPUTS["string"].append_column("clean", EXPECTED["regex_string"].column("col"))
EXPECTED["regex_parse_output"] = INPUTS["regex_parse_list"].append_column(
    "parsed",
    EXPECTED["regex_parse_list"].column("col"),
)


def nested_expected(input_key: str, output_key: str, *, output_column: str | None = None) -> pa.Table:
    """Apply a shared scalar expectation to the nested target field.

    :param str input_key: Name of the nested input fixture.
    :param str output_key: Name of the scalar expected fixture.
    :param str | None output_column: Optional sibling field appended to the struct.
    :return pa.Table: Expected nested table.
    """
    source = INPUTS[input_key]
    expected = EXPECTED[output_key]
    value_field = expected.schema.field("col").with_name("value").with_metadata({"source": "nested-spec"})
    fields = [value_field, source.schema.field("payload").type[1]]
    if output_column is not None:
        fields[0] = source.schema.field("payload").type[0]
        fields.append(value_field.with_name(output_column).with_metadata(None))
    payload_type = pa.struct(fields)
    source_payload = source.column("payload").combine_chunks()
    values = source_payload.field("value").to_pylist()
    expected_values = expected.column("col").combine_chunks().to_pylist()
    siblings = source_payload.field("sibling").to_pylist()
    records = []
    for index, sibling in enumerate(siblings):
        record = {"value": expected_values[index], "sibling": sibling}
        if output_column is not None:
            record["value"] = values[index]
            record[output_column] = expected_values[index]
        records.append(record)
    return pa.Table.from_arrays(
        [pa.array(records, type=payload_type)],
        schema=pa.schema([source.schema.field("payload").with_type(payload_type)], metadata=source.schema.metadata),
    )


EXPECTED["nested_string_prefix"] = nested_expected("struct_string", "string_prefix")
EXPECTED["nested_prefix"] = nested_expected("struct_string", "prefix_string")
EXPECTED["nested_prefix_int"] = nested_expected("struct_int64", "prefix_int8")
EXPECTED["nested_prefix_list"] = nested_expected("struct_list_string", "prefix_list")
EXPECTED["nested_prefix_append"] = nested_expected("struct_string", "prefix_string", output_column="curie")
EXPECTED["nested_regex"] = nested_expected("struct_string", "regex_string")
EXPECTED["nested_dates"] = nested_expected("struct_string", "dates")
EXPECTED["nested_boolean"] = nested_expected("struct_boolean", "boolean_pair")
EXPECTED["nested_sentinel"] = nested_expected("struct_string", "sentinel")
EXPECTED["nested_split"] = nested_expected("struct_delimited", "split_values", output_column="parts")
DERIVED_EXPECTED: Final[frozenset[str]] = frozenset({"boolean_pair", "split_values"})


def chained_table() -> pa.Table:
    """Construct the expected nested parse-and-prefix integration result.

    :return pa.Table: List-of-struct table with parsed and prefixed taxon fields.
    """
    item_type = pa.struct([pa.field("name", pa.string()), pa.field("percent", pa.float64())])
    hit_type = pa.struct(
        [
            pa.field("raw_taxa", pa.string()),
            pa.field("rank", pa.string(), nullable=False),
            pa.field("parsed_taxa", pa.list_(item_type)),
        ],
    )
    values = [
        [
            {
                "raw_taxa": "g__Nitrososphaera 91.07%, g__TA-21 1.79%",
                "rank": "genus",
                "parsed_taxa": [
                    {"name": "gtdb:g__Nitrososphaera", "percent": 91.07},
                    {"name": "gtdb:g__TA-21", "percent": 1.79},
                ],
            },
        ],
        None,
    ]
    return pa.Table.from_arrays([pa.array(values, type=pa.list_(hit_type))], names=["hits"])


EXPECTED["chained"] = chained_table()
