"""Unit tests for ``cdm_data_loaders.utils.paths``."""

from pathlib import Path

from cdm_data_loaders.utils.paths import REPO_ROOT, SCHEMAS_DIR, check_or_write_files


def test_repo_root_and_schemas_dir_resolve_expected_directories() -> None:
    """REPO_ROOT and SCHEMAS_DIR point to the repository root and bundled schemas package."""
    assert (REPO_ROOT / "pyproject.toml").is_file()
    assert SCHEMAS_DIR == REPO_ROOT / "src" / "cdm_data_loaders" / "schemas"
    assert SCHEMAS_DIR.is_dir()


def test_check_or_write_files_reports_stale_and_writes_updates(tmp_path: Path) -> None:
    """check_or_write_files detects stale targets, writes missing/updated files, and passes clean checks."""
    out_file = tmp_path / "nested" / "schema.py"
    assert check_or_write_files([(out_file, "x = 1\n")], check=True, repo_root=tmp_path) == 1
    assert not out_file.exists()
    assert check_or_write_files([(out_file, "x = 1\n")], check=False, repo_root=tmp_path) == 0
    assert out_file.read_text(encoding="utf-8") == "x = 1\n"
    assert check_or_write_files([(out_file, "x = 1\n")], check=True, repo_root=tmp_path) == 0
