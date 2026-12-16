"""Unit tests for XML-to-Arrow record coercion helpers."""

import functools
from pathlib import Path
from typing import Final

import pyarrow as pa
import pytest
import xmlschema
from lxml.etree import fromstring

from cdm_data_loaders.coercion.xml import (
    make_xml_element_converter,
    make_xml_level_converters,
)
from cdm_data_loaders.converters.exceptions.facades.xsd_to_pyarrow import (
    FieldNameCollisionError,
    WildcardAttributeError,
)
from cdm_data_loaders.converters.facades.xsd_to_pyarrow import generate_pyarrow_schema
from cdm_data_loaders.schemas.uniprot.schema import SCHEMAS as UNIPROT_SCHEMAS
from tests.helpers.paths_and_constants import BASE_DIR

XSD_DATA_DIR: Final[Path] = (BASE_DIR / "specs" / "schema_converters" / "xsd_to_pyarrow").resolve()


def test_make_xml_level_converters_pass_struct_and_leaf_elements() -> None:
    """make_xml_level_converters converts both complex struct elements and scalar leaf elements at a level."""
    uniprot_xsd = xmlschema.XMLSchema(XSD_DATA_DIR / "examples" / "uniprot" / "uniprot.xsd")
    converters = make_xml_level_converters(uniprot_xsd, 1)
    assert set(converters.keys()) == {"entry", "copyright"}

    copyright_elem = fromstring(
        b'<copyright xmlns="https://uniprot.org/uniprot">Copyrighted by the UniProt Consortium</copyright>'
    )
    converted_copyright = converters["copyright"](copyright_elem)
    assert converted_copyright == {"__text": "Copyrighted by the UniProt Consortium"}
    table = pa.Table.from_pylist([converted_copyright], schema=UNIPROT_SCHEMAS["copyright"])
    assert table.to_pylist() == [{"__text": "Copyrighted by the UniProt Consortium"}]


def test_make_xml_level_converters_fail_nested_unsupported_xsd_construct() -> None:
    """Raise XsdToPyArrowError when a level element's complex subtree contains xs:anyAttribute."""
    bad_level_xsd = """<?xml version="1.0" encoding="UTF-8"?>
    <xs:schema xmlns:xs="http://www.w3.org/2001/XMLSchema">
      <xs:complexType name="BadChild">
        <xs:sequence><xs:element name="v" type="xs:string"/></xs:sequence>
        <xs:anyAttribute processContents="skip"/>
      </xs:complexType>
      <xs:element name="root">
        <xs:complexType>
          <xs:sequence>
            <xs:element name="item">
              <xs:complexType>
                <xs:sequence><xs:element name="bad" type="BadChild"/></xs:sequence>
              </xs:complexType>
            </xs:element>
          </xs:sequence>
        </xs:complexType>
      </xs:element>
    </xs:schema>
    """
    with pytest.raises(WildcardAttributeError, match="xs:anyAttribute"):
        make_xml_level_converters(xmlschema.XMLSchema(bad_level_xsd), 1)


@pytest.mark.parametrize(
    "entry_point",
    [
        pytest.param("make_xml_element_converter", id="make-xml-element-converter"),
        pytest.param("make_xml_level_converters", id="make-xml-level-converters"),
    ],
)
@pytest.mark.parametrize(
    ("bad_depth", "exc_cls"),
    [
        pytest.param(0, ValueError, id="zero"),
        pytest.param(-2, ValueError, id="negative"),
        pytest.param(True, TypeError, id="bool-true"),
        pytest.param(False, TypeError, id="bool-false"),
    ],
)
def test_xml_coercion_entry_points_fail_invalid_max_recursion_depth(
    entry_point: str,
    bad_depth: int,
    exc_cls: type[Exception],
) -> None:
    """Reject non-positive or boolean max_recursion_depth across XML coercion entry points."""
    simple_xsd = xmlschema.XMLSchema(
        """<?xml version="1.0" encoding="UTF-8"?>
        <xs:schema xmlns:xs="http://www.w3.org/2001/XMLSchema">
          <xs:element name="root">
            <xs:complexType>
              <xs:sequence><xs:element name="id" type="xs:string"/></xs:sequence>
            </xs:complexType>
          </xs:element>
        </xs:schema>
        """
    )
    if entry_point == "make_xml_element_converter":
        call = functools.partial(make_xml_element_converter, simple_xsd, "root", max_recursion_depth=bad_depth)
    else:
        call = functools.partial(make_xml_level_converters, simple_xsd, 0, max_recursion_depth=bad_depth)

    with pytest.raises(exc_cls, match="max_recursion_depth"):
        call()


def test_make_xml_level_converters_pass_nil_leaf_element() -> None:
    """make_xml_level_converters returns an empty dict for a nil scalar leaf element."""
    leaf_xsd = xmlschema.XMLSchema(
        """<?xml version="1.0" encoding="UTF-8"?>
        <xs:schema xmlns:xs="http://www.w3.org/2001/XMLSchema">
          <xs:element name="root">
            <xs:complexType>
              <xs:sequence><xs:element name="note" type="xs:string" nillable="true"/></xs:sequence>
            </xs:complexType>
          </xs:element>
        </xs:schema>
        """
    )
    note_conv = make_xml_level_converters(leaf_xsd, 1)["note"]
    assert note_conv(fromstring(b'<note xmlns:xsi="http://www.w3.org/2001/XMLSchema-instance" xsi:nil="true"/>')) == {}


@pytest.mark.parametrize(
    "content_block",
    [
        pytest.param(
            '<xs:simpleContent><xs:extension base="xs:string"><xs:attribute name="_text" type="xs:string"/></xs:extension></xs:simpleContent>',
            id="simple-content",
        ),
        pytest.param(
            '<xs:sequence><xs:element name="inline" type="xs:string" minOccurs="0"/></xs:sequence><xs:attribute name="_text" type="xs:string"/>',
            id="mixed-content",
        ),
    ],
)
def test_attr_text_field_collision_fail_raises_e8(content_block: str) -> None:
    """Reject XSD complex types whose _text attribute collides with the __text content field."""
    mixed_attr = ' mixed="true"' if "mixed" in content_block or "inline" in content_block else ""
    xsd = xmlschema.XMLSchema(
        f"""<?xml version="1.0" encoding="UTF-8"?>
        <xs:schema xmlns:xs="http://www.w3.org/2001/XMLSchema">
          <xs:element name="entry">
            <xs:complexType{mixed_attr}>
              {content_block}
            </xs:complexType>
          </xs:element>
        </xs:schema>
        """
    )
    with pytest.raises(FieldNameCollisionError, match="collision"):
        generate_pyarrow_schema(xsd, "entry")
    with pytest.raises(FieldNameCollisionError, match="collision"):
        make_xml_element_converter(xsd, "entry")
