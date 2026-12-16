"""Expected PyArrow schema for 03_mixed_content_raw_text (xml_tag='article')."""

from typing import Final

import pyarrow as pa

EXPECTED_SCHEMA: Final = pa.schema(
    [
        pa.field("title", pa.string(), nullable=False, metadata={"xsd_type": "xs:string"}),
        pa.field(
            "abstractText",
            pa.list_(
                pa.field(
                    "item",
                    pa.struct(
                        [
                            pa.field("_Label", pa.string(), nullable=True, metadata={"xsd_type": "xs:string"}),
                            pa.field("__text", pa.string(), nullable=True, metadata={"xsd_type": "xs:string"}),
                        ]
                    ),
                    nullable=True,
                ),
            ),
            nullable=True,
        ),
    ]
)
