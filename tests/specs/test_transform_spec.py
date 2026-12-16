"""Tests for transform manifest validation and execution helpers."""

import importlib.util
from pathlib import Path
from typing import Final

import pytest
from pydantic import ValidationError

from specs._loader.transform_spec import TransformRun
from tests.helpers.paths_and_constants import BASE_DIR

EXECUTOR_PATH: Final[Path] = BASE_DIR / "specs" / "transforms" / "pyarrow" / "shared" / "executor.py"
EXECUTOR_SPEC: Final = importlib.util.spec_from_file_location("_fixture_transform_executor_validation", EXECUTOR_PATH)
assert EXECUTOR_SPEC is not None
assert EXECUTOR_SPEC.loader is not None
EXECUTOR: Final = importlib.util.module_from_spec(EXECUTOR_SPEC)
EXECUTOR_SPEC.loader.exec_module(EXECUTOR)


@pytest.mark.parametrize(
    "raw_run",
    [
        pytest.param(
            {"id": "missing-outcome", "input": "string", "input_type": "string"},
            id="missing-outcome",
        ),
        pytest.param(
            {
                "id": "two-outcomes",
                "input": "string",
                "input_type": "string",
                "output_type": "string",
                "expected": "prefix_string",
                "error": {"type": "TypeError", "match": "bad"},
            },
            id="two-outcomes",
        ),
        pytest.param(
            {
                "id": "missing-output-type",
                "input": "string",
                "input_type": "string",
                "expected": "prefix_string",
            },
            id="missing-output-type",
        ),
        pytest.param(
            {
                "id": "error-example",
                "input": "string",
                "input_type": "string",
                "error": {"type": "TypeError", "match": "bad"},
                "example": True,
            },
            id="error-example",
        ),
    ],
)
def test_transform_run_fail_invalid_outcome(raw_run: dict[str, object]) -> None:
    """Reject runs without exactly one outcome and passing runs without output types."""
    with pytest.raises(ValidationError, match="transform run"):
        TransformRun.model_validate(raw_run)


def test_expected_table_fail_error_run() -> None:
    """Reject expected-table resolution for a rejection run."""
    run = TransformRun(
        id="failure",
        input="string",
        input_type="string",
        error={"type": "TypeError", "match": "bad"},
    )
    with pytest.raises(ValueError, match="has no expected table"):
        EXECUTOR.expected_table(run)


@pytest.mark.parametrize(
    ("name", "expected_type"),
    [
        pytest.param("TypeError", TypeError, id="builtin"),
        pytest.param("pyarrow.ArrowInvalid", EXECUTOR.pa.ArrowInvalid, id="pyarrow"),
    ],
)
def test_resolve_error_type_pass(name: str, expected_type: type[Exception]) -> None:
    """Resolve built-in and dotted PyArrow exception classes."""
    assert EXECUTOR.resolve_error_type(name) is expected_type


def test_resolve_error_type_fail_not_exception() -> None:
    """Reject manifest names that do not identify exception classes."""
    with pytest.raises(TypeError, match="is not an exception class"):
        EXECUTOR.resolve_error_type("pathlib.Path")
