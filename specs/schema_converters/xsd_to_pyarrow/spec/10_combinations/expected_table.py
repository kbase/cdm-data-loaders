"""Expected PyArrow table for 10_combinations (xml_tag='record')."""

from typing import Final

import pyarrow as pa
from expected_schema import EXPECTED_SCHEMA

EXPECTED_TABLE: Final = pa.Table.from_pylist(
    [
        {"_id": "r01"},
        {"_id": "r02", "plain": "a", "plainList": ["x"], "bounded": ["only"]},
        {"_id": "r03", "plainList": ["x", None, None, "y"], "bounded": ["b1", "b2"]},
        {"_id": "r04", "plain": "a < b & c", "plainList": ["padded", "Tom & Jerry"]},
        {
            "_id": "r05",
            "label": {"_lang": "en", "__text": "Hello"},
            "labelList": [
                {"_lang": "en", "_source": "curated", "__text": "one"},
                {"__text": "two"},
                {"_lang": "fr"},
                None,
            ],
        },
        {"_id": "r06", "label": {"__text": "Hello"}, "labelList": [{"__text": "solo"}]},
        {"_id": "r07", "label": {"_lang": "de"}, "textNoAttr": "t", "measure": {"_unit": "kg", "__text": 3.5}},
        {"_id": "r08", "measure": {"__text": 7.0}},
        {"_id": "r09", "flag": {"_on": True}, "flagList": [{"_on": False}, None], "marker": ["", ""]},
        {"_id": "r10", "flagList": [{"_on": True}], "marker": [""]},
        {
            "_id": "r11",
            "group": {"name": "g1", "alias": ["a1", "a2"]},
            "entity": [
                {
                    "_type": "person",
                    "_name": "attr-name",
                    "name": "child-name",
                    "prop": [{"_key": "k1", "_value": "v1"}, {"_key": "k2"}],
                },
                {"_type": "org"},
            ],
        },
        {"_id": "r12", "group": {"name": "g2"}, "box": {"item": ["1"]}, "entity": [{"prop": [{"_key": "only"}]}]},
        {
            "_id": "r13",
            "para": [
                {"__text": "plain text"},
                {"__text": "Hello\n            <b>world</b> again"},
                {"__text": "<b>x</b>"},
                None,
                {"__text": "A\n            <b>1</b>B\n            <i>2</i>C\n            <b>3</b>"},
                {"_style": "em", "__text": "Intro\n            <b>bold</b>"},
            ],
            "note": {"_kind": "aside", "__text": "side text"},
            "remark": "just text",
        },
        {"_id": "r14", "para": [{"__text": "<i>only italic</i>"}, {"_style": "x"}], "note": {"__text": "bare note"}},
        {
            "_id": "r15",
            "note": {"_kind": "empty"},
            "optA": ["a1", "a2"],
            "optB": [{"_lang": "en", "__text": "b1"}, {"__text": "b2"}],
        },
        {"_id": "r16", "optA": ["solo"], "pairs": {"k": ["a"], "v": ["1"]}},
        {"_id": "r17", "optB": [None], "pairs": {"k": ["a", "b"], "v": ["1", "2"]}},
        {
            "_id": "r18",
            "book": {
                "title": "Book title",
                "chapter": [
                    {"title": [{"__text": "Ch1"}]},
                    {"title": [{"_lang": "en", "__text": "Ch2"}, {"__text": "Ch2 alt"}]},
                ],
            },
        },
        {"_id": "r19", "book": {"title": "Lonely"}},
        {
            "_id": "r20",
            "left": {"node": {"leaf": "l1"}},
            "right": {"node": {"leaf": [{"__text": "r1"}, {"_lang": "en", "__text": "r2"}]}},
        },
        {"_id": "r21", "left": {"node": {"leaf": ""}}, "right": {"node": {"leaf": [{"__text": "r"}]}}},
        {
            "_id": "r22",
            "tree": {
                "_label": "root",
                "branch": [
                    {"_label": "a", "branch": ['{"_label": "a1"}', '{"_label": "a2", "branch": [{"_label": "a2x"}]}']},
                    None,
                ],
            },
        },
        {"_id": "r23", "tree": {"_label": "t", "branch": [{"branch": ['{"_label": "deep"}']}]}},
        {
            "_id": "r24",
            "shared": ["s1"],
            "derived": {"_baseAttr": "b", "_extraAttr": "e", "baseField": "base", "extraField": ["x1"]},
        },
        {"_id": "r25", "shared": ["s1", "s2"], "derived": {"extraField": ["x1", "x2"]}},
    ],
    schema=EXPECTED_SCHEMA,
)
