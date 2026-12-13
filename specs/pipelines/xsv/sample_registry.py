"""Entity schema registry for XSV multi-schema specification cases."""

import json
from pathlib import Path
from typing import Any, Final

SPEC_DIR: Final = Path(__file__).parent / "spec"


def _load_schema(rel_path: str) -> dict[str, Any]:
    return json.loads((SPEC_DIR / rel_path).read_text(encoding="utf-8"))


ENTITY_SCHEMAS: Final[dict[str, dict[str, Any]]] = {
    "projects": _load_schema("14_multi_entity_schemas/schema.json"),
    "experiments": _load_schema("14_multi_entity_schemas/experiment_schema.json"),
    "missing_entity": _load_schema("14_multi_entity_schemas/schema.json"),
}
