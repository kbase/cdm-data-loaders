"""Executable tests for the manifest-driven PyArrow transform specification."""

import importlib.util
from pathlib import Path
from typing import Final

import pyarrow as pa
import pytest
from _pytest.mark.structures import ParameterSet

from specs._loader.converter_spec import load_rules
from specs._loader.transform_spec import TransformCase, TransformRun, load_transform_cases
from tests.helpers.paths_and_constants import BASE_DIR

SPEC_DIR: Final[Path] = BASE_DIR / "specs" / "transforms" / "pyarrow"
EXECUTOR_PATH: Final[Path] = SPEC_DIR / "shared" / "executor.py"
EXECUTOR_SPEC: Final = importlib.util.spec_from_file_location("_fixture_pyarrow_transform_executor", EXECUTOR_PATH)
assert EXECUTOR_SPEC is not None
assert EXECUTOR_SPEC.loader is not None
EXECUTOR: Final = importlib.util.module_from_spec(EXECUTOR_SPEC)
EXECUTOR_SPEC.loader.exec_module(EXECUTOR)
CASES: Final[tuple[TransformCase, ...]] = load_transform_cases(SPEC_DIR)
RUN_PARAMS: Final[tuple[ParameterSet, ...]] = tuple(
    pytest.param(case, run, id=f"{case.name}-{run.id}") for case in CASES for run in case.runs
)


@pytest.mark.parametrize(("case", "run"), RUN_PARAMS)
def test_transform_spec_run_pass_or_expected_error(case: TransformCase, run: TransformRun) -> None:
    """Execute each manifest run and compare its full table or expected exception."""
    if run.error is not None:
        error_type = EXECUTOR.resolve_error_type(run.error.type)
        with pytest.raises(error_type, match=run.error.match):
            EXECUTOR.execute_transform_run(case, run)
        return

    result = EXECUTOR.execute_transform_run(case, run)
    expected = EXECUTOR.expected_table(run)
    result.validate(full=True)
    assert result.schema.equals(expected.schema, check_metadata=True)
    assert result.to_pylist() == expected.to_pylist()
    assert [column.num_chunks for column in result.columns] == [column.num_chunks for column in expected.columns]


def test_transform_spec_manifests_cover_rules_transforms_and_fixtures() -> None:
    """Require valid rule references, complete transform cases, and used fixture registry entries."""
    catalogue = load_rules(SPEC_DIR / "rules.yaml")
    used_rules = {rule_id for case in CASES for rule_id in case.rules}
    assert used_rules == set(catalogue.rules)
    assert {case.transform for case in CASES} == {*EXECUTOR.TRANSFORMS, "chained_parse_prefix"}

    used_inputs = {run.input for case in CASES for run in case.runs}
    used_expected = {run.expected for case in CASES for run in case.runs if run.expected is not None}
    assert used_inputs == set(EXECUTOR.INPUTS)
    assert used_expected == set(EXECUTOR.EXPECTED) - EXECUTOR.DERIVED_EXPECTED
    assert all(run.input_type for case in CASES for run in case.runs)
    assert all(run.output_type for case in CASES for run in case.runs if run.error is None)
    assert all(any(run.example for run in case.runs) for case in CASES)


def test_transform_spec_expected_fixtures_are_valid_arrow_tables() -> None:
    """Validate every expected table independently of transform execution."""
    for table in EXECUTOR.EXPECTED.values():
        assert isinstance(table, pa.Table)
        table.validate(full=True)
