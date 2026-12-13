"""Unit tests for the ``jsonschema_to_pyarrow`` CLI and bundled NCBI Datasets schema synchronization."""

import json
import re
from collections.abc import Callable
from pathlib import Path
from typing import Final

import pytest
from pydantic import ValidationError

import cdm_data_loaders.cli.jsonschema_to_pyarrow as jsonschema_to_pyarrow_cli_module
from cdm_data_loaders.cli.jsonschema_to_pyarrow import (
    CONFIGS as SCHEMA_CODEGEN_CONFIGS,
)
from cdm_data_loaders.cli.jsonschema_to_pyarrow import (
    JsonSchemaCodegenConfig,
    JsonSchemaToPyArrowCliSettings,
    generate_python_schema,
    render_schema_module,
)
from cdm_data_loaders.cli.jsonschema_to_pyarrow import (
    cli as jsonschema_to_pyarrow_cli,
)
from cdm_data_loaders.core.codegen import run_bundled_codegen
from cdm_data_loaders.utils.paths import SCHEMAS_DIR

DATASET_REPORT_JSONSCHEMA: Final[Path] = SCHEMAS_DIR / "ncbi_datasets" / "datasetReport.schema.json"
RECURSIVE_JSON_SCHEMA: Final[str] = json.dumps(
    {
        "$schema": "https://json-schema.org/draft/2020-12/schema",
        "type": "object",
        "$defs": {
            "Node": {
                "type": "object",
                "properties": {"val": {"type": "string"}, "next": {"$ref": "#/$defs/Node"}},
            }
        },
        "properties": {"head": {"$ref": "#/$defs/Node"}},
    }
)


@pytest.mark.parametrize(
    "config",
    SCHEMA_CODEGEN_CONFIGS,
    ids=[c.output.parent.name for c in SCHEMA_CODEGEN_CONFIGS],
)
def test_precomputed_jsonschema_modules_pass_match_generator_output(config: JsonSchemaCodegenConfig) -> None:
    """Committed ncbi_datasets schema.py module matches jsonschema_to_pyarrow codegen output."""
    assert config.output.read_text(encoding="utf-8") == render_schema_module(config)


def test_run_bundled_codegen_pass_check_clean() -> None:
    """run_bundled_codegen returns zero when all committed JSON Schema modules are up to date."""
    assert run_bundled_codegen(SCHEMA_CODEGEN_CONFIGS, render_schema_module, check=True) == 0


@pytest.mark.parametrize(
    (
        "mode",
        "extra_args",
        "output_rel",
        "expected_snippets",
        "excluded_regex",
    ),
    [
        pytest.param("bundled-check", ("--bundled", "--check"), None, (), None, id="bundled-check-committed"),
        pytest.param("bundled-write", ("--bundled",), "configured_schema.py", (), None, id="bundled-write"),
        pytest.param(
            "dataset-report",
            (),
            "dataset_report_schema.py",
            (
                "ROOT_STRUCT: Final[pa.StructType]",
                "SCHEMA: Final[pa.Schema]",
                "generated from datasetReport.schema.json.",
            ),
            None,
            id="custom-jsonschema-file",
        ),
        pytest.param(
            "recursive",
            ("--max-recursion-depth", "1"),
            "nested/dir/dataset_schema.py",
            ('pa.field("next", pa.string()',),
            r"pa\.field\(\s*\"next\",\s*pa\.struct\(",
            id="nested-output-depth-one",
        ),
        pytest.param(
            "recursive",
            (),
            "nested/dir/dataset_schema.py",
            ('pa.field(\n            "next",\n            pa.struct(',),
            None,
            id="nested-output-default-depth",
        ),
        pytest.param(
            "clean-check",
            ("--check",),
            "clean_schema.py",
            (),
            None,
            id="single-file-check-clean",
        ),
    ],
)
def test_jsonschema_to_pyarrow_cli_pass_invocations(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    mode: str,
    extra_args: tuple[str, ...],
    output_rel: str | None,
    expected_snippets: tuple[str, ...],
    excluded_regex: str | None,
) -> None:
    """jsonschema_to_pyarrow CLI executes bundled and single-file generation and clean checks."""
    if mode == "bundled-check":
        assert jsonschema_to_pyarrow_cli.run(cli_args=list(extra_args)) is None
        return

    assert output_rel is not None
    output_file = tmp_path / output_rel
    if mode == "bundled-write":
        temp_cfg = JsonSchemaCodegenConfig(
            schemas=DATASET_REPORT_JSONSCHEMA,
            output=output_file,
            docstring="Temporary configured JSON schema.",
        )
        monkeypatch.setattr(jsonschema_to_pyarrow_cli_module, "CONFIGS", (temp_cfg,))
        monkeypatch.setattr(jsonschema_to_pyarrow_cli_module, "REPO_ROOT", tmp_path)
        assert jsonschema_to_pyarrow_cli.run(cli_args=list(extra_args)) is None
        assert output_file.is_file()
        return

    if mode == "dataset-report":
        schema_path = DATASET_REPORT_JSONSCHEMA
    else:
        schema_path = tmp_path / "recursive.schema.json"
        schema_path.write_text(RECURSIVE_JSON_SCHEMA, encoding="utf-8")

    if mode == "clean-check":
        monkeypatch.setattr(jsonschema_to_pyarrow_cli_module, "REPO_ROOT", tmp_path)
        output_file.parent.mkdir(parents=True, exist_ok=True)
        clean_cfg = JsonSchemaCodegenConfig(
            schemas=schema_path,
            output=output_file,
            docstring=f"PyArrow schema and reusable struct components generated from {schema_path.name}.",
        )
        output_file.write_text(render_schema_module(clean_cfg), encoding="utf-8")

    cli_args = ["--schema-file", str(schema_path), "--output", str(output_file), *extra_args]
    assert jsonschema_to_pyarrow_cli.run(cli_args=cli_args) is None
    if mode == "clean-check":
        return

    generated = output_file.read_text(encoding="utf-8")
    for snippet in expected_snippets:
        assert snippet in generated
    if excluded_regex is not None:
        assert re.search(excluded_regex, generated) is None


def test_jsonschema_to_pyarrow_cli_fail_missing_output() -> None:
    """jsonschema_to_pyarrow CLI raises ValidationError when --schema-file is given without --output."""
    with pytest.raises(ValidationError, match="--output"):
        jsonschema_to_pyarrow_cli.run(cli_args=["--schema-file", str(DATASET_REPORT_JSONSCHEMA)])


@pytest.mark.parametrize(
    ("bundled", "output_rel", "expected_stale"),
    [
        pytest.param(True, "configured_schema.py", "stale: configured_schema.py", id="bundled-check-stale"),
        pytest.param(
            False,
            "nested/dir/dataset_schema.py",
            "stale: nested/dir/dataset_schema.py",
            id="single-file-check-stale",
        ),
    ],
)
def test_jsonschema_to_pyarrow_cli_fail_stale_check(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
    *,
    bundled: bool,
    output_rel: str,
    expected_stale: str,
) -> None:
    """jsonschema_to_pyarrow CLI --check exits with code 1 and reports stale relative paths."""
    monkeypatch.setattr(jsonschema_to_pyarrow_cli_module, "REPO_ROOT", tmp_path)
    target = tmp_path / output_rel
    if bundled:
        temp_cfg = JsonSchemaCodegenConfig(
            schemas=DATASET_REPORT_JSONSCHEMA,
            output=target,
            docstring="Temporary configured JSON schema.",
        )
        monkeypatch.setattr(jsonschema_to_pyarrow_cli_module, "CONFIGS", (temp_cfg,))
        cli_args = ["--bundled", "--check"]
    else:
        cli_args = [
            "--schema-file",
            str(DATASET_REPORT_JSONSCHEMA),
            "--output",
            str(target),
            "--max-recursion-depth",
            "1",
            "--check",
        ]

    with pytest.raises(SystemExit) as exc_info:
        jsonschema_to_pyarrow_cli.run(cli_args=cli_args)
    assert exc_info.value.code == 1
    assert not target.exists()
    assert expected_stale in capsys.readouterr().err


@pytest.mark.parametrize(
    ("schema_file", "output_name"),
    [
        pytest.param(None, "out.py", id="missing-schema-file"),
        pytest.param(DATASET_REPORT_JSONSCHEMA, None, id="missing-output"),
    ],
)
def test_generate_python_schema_fail_missing_single_file_targets(
    tmp_path: Path,
    schema_file: Path | None,
    output_name: str | None,
) -> None:
    """generate_python_schema raises ValueError if schema_file or output is None when bundled is False."""
    settings = JsonSchemaToPyArrowCliSettings.model_construct(
        bundled=False,
        check=False,
        schema_file=schema_file,
        output=tmp_path / output_name if output_name is not None else None,
        max_recursion_depth=2,
    )
    with pytest.raises(ValueError, match=r"^schema_file and output must be set when bundled is False$"):
        generate_python_schema(settings)
