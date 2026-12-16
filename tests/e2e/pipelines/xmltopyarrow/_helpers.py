"""Row normalization helpers for ``tests/e2e/pipelines/xmltopyarrow``."""

from typing import Any

from cdm_data_loaders.utils.xml_utils import TEXT_FIELD_NAME
from tests.helpers.cli_assertions import strip_none_values
from tests.helpers.table_readers import DLT_TO_XML_NAMES, strip_metadata_columns


def strip_xsd_arrow_row(row: dict[str, Any]) -> dict[str, Any]:
    """Strip dlt metadata columns, unmangle top-level column names, and drop ``None`` struct fields.

    :param dict[str, Any] row: Raw Arrow-converted dictionary row.
    :return dict[str, Any]: Cleaned row dictionary.
    """
    unmangled = {DLT_TO_XML_NAMES.get(k, k): v for k, v in strip_metadata_columns(row).items()}
    return strip_none_values(unmangled)


def _normalize_xsd_reference_member(member: dict[str, Any]) -> dict[str, Any]:
    """Normalize an ``xmltodict`` member dict to match XSD-typed cardinality and scalar types.

    :param dict[str, Any] member: Raw ``xmltodict`` member dictionary.
    :return dict[str, Any]: Normalized member dictionary.
    """
    normalized = dict(member)
    db_ref = dict(normalized["dbReference"])
    if "property" in db_ref and isinstance(db_ref["property"], dict):
        db_ref["property"] = [db_ref["property"]]
    normalized["dbReference"] = db_ref
    if "sequence" in normalized and isinstance(normalized["sequence"], dict):
        seq = dict(normalized["sequence"])
        if "_length" in seq:
            seq["_length"] = int(seq["_length"])
        if "#text" in seq:
            seq[TEXT_FIELD_NAME] = seq.pop("#text")
        normalized["sequence"] = seq
    return normalized


def normalize_uniref_entry_for_xsd(raw_entry: dict[str, Any]) -> dict[str, Any]:
    """Normalize a raw ``xmltodict`` UniRef entry dict to match XSD-backed Arrow output.

    :param dict[str, Any] raw_entry: Raw ``xmltodict`` UniRef entry dictionary.
    :return dict[str, Any]: Normalized UniRef entry dictionary.
    """
    entry = dict(raw_entry.get("entry", raw_entry))
    if "property" in entry and isinstance(entry["property"], dict):
        entry["property"] = [entry["property"]]
    entry["representativeMember"] = _normalize_xsd_reference_member(entry["representativeMember"])
    if "member" in entry:
        members = entry["member"] if isinstance(entry["member"], list) else [entry["member"]]
        entry["member"] = [_normalize_xsd_reference_member(m) for m in members]
    return entry


def reconstruct_xsd_entries(tables: dict[str, list[dict[str, Any]]]) -> list[dict[str, Any]]:
    """Extract normalized XSD entry dicts from the single Arrow-backed ``entry`` table.

    :param dict[str, list[dict[str, Any]]] tables: Mapping of table names to loaded row lists.
    :return list[dict[str, Any]]: Normalized entry dictionaries.
    """
    return [strip_xsd_arrow_row(row) for row in tables.get("entry", [])]
