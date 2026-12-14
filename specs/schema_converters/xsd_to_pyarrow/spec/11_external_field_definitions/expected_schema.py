"""Expected PyArrow schema with comments loaded from definitions.yaml."""

import pyarrow as pa

EXPECTED_SCHEMA = pa.schema(
    [
        pa.field(
            "_id",
            pa.string(),
            nullable=False,
            metadata={"comment": "External identifier definition.", "xsd_type": "xs:ID"},
        ),
        pa.field(
            "name",
            pa.string(),
            nullable=False,
            metadata={"comment": "Name added by the definitions file.", "xsd_type": "xs:string"},
        ),
        pa.field(
            "primary",
            pa.struct(
                [
                    pa.field(
                        "value",
                        pa.string(),
                        nullable=False,
                        metadata={"comment": "Value specific to the primary detail.", "xsd_type": "xs:string"},
                    )
                ]
            ),
            nullable=False,
        ),
        pa.field(
            "secondary",
            pa.struct(
                [
                    pa.field(
                        "value",
                        pa.string(),
                        nullable=False,
                        metadata={"comment": "Value specific to the secondary detail.", "xsd_type": "xs:string"},
                    )
                ]
            ),
            nullable=False,
        ),
    ]
)
