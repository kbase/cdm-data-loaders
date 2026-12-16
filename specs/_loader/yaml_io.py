"""Cached YAML, settings-file, and Python fixture-module loaders for specification suites."""

import copy
import functools
import json
import sys
import tomllib
from collections.abc import Iterator, Mapping, Sequence
from pathlib import Path
from types import ModuleType
from typing import Any, Final

import yaml

from cdm_data_loaders.core.registry import load_python_module

CASE_MANIFEST: Final[str] = "case.yaml"
SUPPORTED_SETTINGS_SUFFIXES: Final[frozenset[str]] = frozenset({".toml", ".yaml", ".yml", ".json"})


@functools.cache
def _read_yaml_mapping(resolved_path: Path) -> dict[str, Any]:
    """Parse and cache a top-level YAML mapping from a resolved file path.

    :param Path resolved_path: Resolved path to the YAML file.
    :raises TypeError: If the parsed YAML document is not a dictionary.
    :return dict[str, Any]: Parsed YAML dictionary.
    """
    with resolved_path.open(encoding="utf-8") as fh:
        loaded = yaml.safe_load(fh)
    if not isinstance(loaded, dict):
        msg = f"{resolved_path}: expected a mapping at the top level"
        raise TypeError(msg)
    return loaded


def load_yaml_dict(path: Path) -> dict[str, Any]:
    """Load a YAML file whose top-level document is a mapping.

    Returns a fresh copy from the parsed cache so callers can mutate nested
    dictionaries without affecting subsequent reads.

    :param Path path: Path to the YAML file.
    :raises TypeError: If the parsed YAML document is not a dictionary.
    :return dict[str, Any]: Deep copy of the parsed YAML mapping.
    """
    return copy.deepcopy(_read_yaml_mapping(path.resolve()))


def load_settings_file(path: Path) -> dict[str, Any]:
    """Load a settings configuration dictionary from a TOML, YAML, or JSON file.

    :param Path path: Path to a ``.toml``, ``.yaml``, ``.yml``, or ``.json`` settings file.
    :raises ValueError: If the file extension is unsupported.
    :raises TypeError: If the parsed document is not a mapping.
    :return dict[str, Any]: Dictionary of settings values.
    """
    suffix = path.suffix.lower()
    if suffix not in SUPPORTED_SETTINGS_SUFFIXES:
        msg = f"Unsupported settings file extension {suffix!r} for {path}; expected .toml, .yaml, .yml, or .json"
        raise ValueError(msg)
    text = path.read_text(encoding="utf-8")
    if suffix == ".toml":
        loaded: object = tomllib.loads(text)
    elif suffix in {".yaml", ".yml"}:
        loaded = yaml.safe_load(text)
    else:
        loaded = json.loads(text)

    if loaded is None:
        return {}
    if not isinstance(loaded, dict):
        msg = f"{path}: expected a mapping at the top level, got {type(loaded).__name__}"
        raise TypeError(msg)
    return dict(loaded)


def load_spec_module(
    path: Path,
    *,
    sibling_binding: tuple[str, str] | None = None,
    module_name: str | None = None,
    register_in_sys_modules: bool = False,
) -> ModuleType:
    """Import a standalone Python specification fixture file with optional sibling binding.

    :param Path path: Path to the ``.py`` fixture module.
    :param tuple[str, str] | None sibling_binding: Optional ``(module_name, sibling_filename)`` bound temporarily during import.
    :param str | None module_name: Optional explicit module name for the loaded file.
    :param bool register_in_sys_modules: Retain loaded module in ``sys.modules`` after execution.
    :raises ValueError: If loading the module fails.
    :return ModuleType: Executed Python module object.
    """
    if sibling_binding is not None:
        binding_name, sibling_filename = sibling_binding
        sibling_path = path.parent / sibling_filename
        if path.stem != binding_name and sibling_path.is_file():
            prev = sys.modules.get(binding_name)
            sys.modules[binding_name] = load_python_module(sibling_path)
            try:
                return load_python_module(
                    path,
                    module_name=module_name,
                    register_in_sys_modules=register_in_sys_modules,
                )
            finally:
                if prev is None:
                    sys.modules.pop(binding_name, None)
                else:
                    sys.modules[binding_name] = prev
    return load_python_module(
        path,
        module_name=module_name,
        register_in_sys_modules=register_in_sys_modules,
    )


def load_spec_attr[T](
    path: Path,
    attr_name: str,
    expected_type: type[T],
    *,
    sibling_binding: tuple[str, str] | None = None,
) -> T:
    """Load and validate an expected attribute from a Python fixture file.

    :param Path path: Path to the ``.py`` fixture module.
    :param str attr_name: Attribute name defined on ``path``.
    :param type[T] expected_type: Expected runtime type of the attribute.
    :param tuple[str, str] | None sibling_binding: Optional ``(module_name, sibling_filename)`` bound temporarily during import.
    :raises AttributeError: If ``attr_name`` is missing from ``path``.
    :raises TypeError: If the loaded attribute does not match ``expected_type``.
    :return T: Validated attribute value.
    """
    mod = load_spec_module(path, sibling_binding=sibling_binding)
    if not hasattr(mod, attr_name):
        msg = f"{path} has no attribute {attr_name!r}"
        raise AttributeError(msg)
    val = getattr(mod, attr_name)
    if not isinstance(val, expected_type):
        msg = f"Expected {path}:{attr_name} to be {expected_type.__name__}, got {type(val).__name__}"
        raise TypeError(msg)
    return val


def format_case_anchor(suite: str, name: str) -> str:
    """Format a deterministic lowercase HTML anchor ID from a suite and case name.

    :param str suite: Suite identifier (e.g. ``"spec"`` or ``"presets/pubmed"``).
    :param str name: Case directory name.
    :return str: Lowercase kebab-case HTML anchor string.
    """
    return f"case-{suite}-{name}".replace("/", "-").replace("_", "-").lower()


def iter_spec_dirs(specs_root: Path) -> Iterator[Path]:
    """Yield sorted specification subdirectories under ``specs_root`` that contain ``rules.yaml``.

    :param Path specs_root: Root directory containing specification subdirectories.
    :return Iterator[Path]: Sorted iterator of specification directory paths.
    """
    if not specs_root.is_dir():
        return
    for candidate in sorted(specs_root.iterdir()):
        if candidate.is_dir() and (candidate / "rules.yaml").is_file():
            yield candidate


def discover_pipeline_presets(spec_dir: Path, raw_rules: Mapping[str, Any] | None = None) -> tuple[str, ...]:
    """Resolve ordered preset names for a pipeline specification directory.

    Reads an explicit ``presets`` sequence from ``rules.yaml`` when present, or falls
    back to sorted subdirectories under ``spec_dir / "presets"``.

    :param Path spec_dir: Pipeline specification root directory.
    :param Mapping[str, Any] | None raw_rules: Optional pre-parsed ``rules.yaml`` mapping.
    :raises TypeError: If ``presets`` in ``rules.yaml`` is not a sequence of names.
    :return tuple[str, ...]: Ordered tuple of preset names.
    """
    if raw_rules is None and (rules_file := spec_dir / "rules.yaml").is_file():
        raw_rules = load_yaml_dict(rules_file)
    if raw_rules is not None and (raw_presets := raw_rules.get("presets")) is not None:
        if not isinstance(raw_presets, Sequence) or isinstance(raw_presets, str | bytes):
            msg = f"{spec_dir / 'rules.yaml'}: 'presets' must be a list of strings"
            raise TypeError(msg)
        return tuple(str(item) for item in raw_presets)
    presets_dir = spec_dir / "presets"
    if not presets_dir.is_dir():
        return ()
    return tuple(entry.name for entry in sorted(presets_dir.iterdir()) if entry.is_dir())
