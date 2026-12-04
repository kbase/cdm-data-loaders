"""Unit tests for the ``jsonschema_to_pyarrow`` CLI and bundled NCBI Datasets schema synchronization."""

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
    render_schema_module,
    run_bundled_codegen,
)
from cdm_data_loaders.cli.jsonschema_to_pyarrow import (
    cli as jsonschema_to_pyarrow_cli,
)
from cdm_data_loaders.utils.paths import SCHEMAS_DIR

DATASET_REPORT_JSONSCHEMA: Final[Path] = SCHEMAS_DIR / "ncbi_datasets" / "datasetReport.schema.json"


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
    assert run_bundled_codegen(check=True) == 0


@pytest.mark.parametrize(
    ("extra_args", "output_name", "expected_snippets"),
    [
        pytest.param(("--bundled", "--check"), None, (), id="bundled-check"),
        pytest.param(
            (),
            "dataset_report_schema.py",
            ("ROOT_STRUCT: Final[pa.StructType]", "SCHEMA: Final[pa.Schema]"),
            id="custom-jsonschema-file",
        ),
    ],
)
def test_jsonschema_to_pyarrow_cli_pass_invocations(
    tmp_path: Path,
    extra_args: tuple[str, ...],
    output_name: str | None,
    expected_snippets: tuple[str, ...],
) -> None:
    """jsonschema_to_pyarrow CLI supports --bundled --check and --schema-file mode."""
    if output_name is None:
        assert jsonschema_to_pyarrow_cli.run(cli_args=list(extra_args)) is None
        return

    output_file = tmp_path / output_name
    cli_args = ["--schema-file", str(DATASET_REPORT_JSONSCHEMA), *extra_args, "--output", str(output_file)]
    jsonschema_to_pyarrow_cli.run(cli_args=cli_args)
    generated = output_file.read_text(encoding="utf-8")
    for snippet in expected_snippets:
        assert snippet in generated


def test_jsonschema_to_pyarrow_cli_fail_missing_output() -> None:
    """jsonschema_to_pyarrow CLI raises ValidationError when --schema-file is given without --output."""
    with pytest.raises(ValidationError, match="--output"):
        jsonschema_to_pyarrow_cli.run(cli_args=["--schema-file", str(DATASET_REPORT_JSONSCHEMA)])


def test_jsonschema_to_pyarrow_cli_pass_bundled_stale_write_recheck_lifecycle(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    """jsonschema_to_pyarrow CLI --bundled --check fails on stale files, writes on --bundled, and passes re-check."""
    stale_target = tmp_path / "configured_schema.py"
    temp_cfg = JsonSchemaCodegenConfig(
        schemas=DATASET_REPORT_JSONSCHEMA,
        output=stale_target,
        docstring="Temporary configured JSON schema.",
    )
    monkeypatch.setattr(jsonschema_to_pyarrow_cli_module, "CONFIGS", (temp_cfg,))
    with pytest.raises(SystemExit) as exc_info:
        jsonschema_to_pyarrow_cli.run(cli_args=["--bundled", "--check"])
    assert exc_info.value.code == 1
    assert "stale:" in capsys.readouterr().err

    jsonschema_to_pyarrow_cli.run(cli_args=["--bundled"])
    assert stale_target.is_file()
    jsonschema_to_pyarrow_cli.run(cli_args=["--bundled", "--check"])
