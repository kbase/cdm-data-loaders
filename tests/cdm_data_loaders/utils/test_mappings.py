"""Unit tests for ``cdm_data_loaders.utils.mappings``."""

import pytest
from frozendict import frozendict

from cdm_data_loaders.utils.mappings import freeze_dict


def test_freeze_dict_pass_returns_frozendict_copy() -> None:
    """Return a shallow immutable ``frozendict`` copy without mutating the source mapping."""
    source = {"a": 1, "b": 2}
    frozen = freeze_dict(source)

    assert isinstance(frozen, frozendict)
    assert frozen == {"a": 1, "b": 2}
    source["c"] = 3
    assert "c" not in frozen
    with pytest.raises(TypeError):
        frozen["a"] = 99  # type: ignore[index]


def test_freeze_dict_pass_empty_mapping() -> None:
    """Return an empty ``frozendict`` for an empty input mapping."""
    frozen = freeze_dict({})

    assert isinstance(frozen, frozendict)
    assert frozen == {}
