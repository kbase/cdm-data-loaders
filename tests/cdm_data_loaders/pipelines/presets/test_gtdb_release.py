"""Unit tests for ``cdm_data_loaders.pipelines.presets.gtdb_release``."""

import gzip
from pathlib import Path
from typing import Any

import pandas as pd
import pytest
from frozendict import frozendict
from pydantic import ValidationError
from pydantic_settings import CliApp, SettingsError

from cdm_data_loaders.core.cli import CliRunner
from cdm_data_loaders.datasets.gtdb.gtdb_ncbi_xls import GTDB_VS, NCBI_VS, RANK_PLURALS, expected_sheet_headers
from cdm_data_loaders.pipelines.presets.gtdb import GTDB_HOOKS_MODULE, GTDB_PIPELINE_NAME, GtdbSettings
from cdm_data_loaders.pipelines.presets.gtdb_release import (
    AUXILLARY_FILES_DIR,
    DERIVED_DIR_NAME,
    GTDB_RELEASE_PIPELINE_NAME,
    GtdbReleaseInputs,
    GtdbReleaseSettings,
    _link_or_copy_dir,
    _link_or_copy_file,
    _stage_derived_comparison_dirs,
    build_gtdb_settings,
    cli,
    discover_release_inputs,
    run_gtdb_release_pipeline,
    stage_gtdb_release,
)
from cdm_data_loaders.schemas.gtdb.schema import (
    GTDB_METADATA_TABLE,
    GTDB_TAXONOMY_TABLE,
    GTDB_VS_NCBI_TABLE,
    NCBI_VS_GTDB_TABLE,
)
from tests.helpers.cli_assertions import (
    assert_cli_field_roundtrips,
    check_settings,
    make_cts_settings,
    settings_to_argv,
)
from tests.helpers.paths_and_constants import LOCAL_FS


def _write_workbook(dest: Path, direction: str, major_release: str = "232") -> None:
    """Create a minimal valid GTDB/NCBI Excel workbook at ``dest``."""
    dest.parent.mkdir(parents=True, exist_ok=True)
    row_by_rank: dict[str, tuple[str, int, int, str]] = {
        "Phylum": ("p__Thermoplasmatota", 10, 1, "p__Thermoplasmatota 100.0%"),
        "Class": ("c__Thermoplasmata", 10, 1, "c__Thermoplasmata 100.0%"),
        "Order": ("o__Halobacteriales", 10, 1, "o__Halobacteriales 100.0%"),
        "Family": ("f__Methanobacteriaceae", 10, 1, "f__Methanobacteriaceae 100.0%"),
        "Genus": ("g__Methanocatella", 10, 1, "g__Methanocatella 100.0%"),
        "Species": ("s__Methanocatella smithii", 10, 1, "s__Methanocatella smithii 100.0%"),
    }
    with pd.ExcelWriter(dest, engine="openpyxl") as writer:
        for sheet_name, row in row_by_rank.items():
            headers = expected_sheet_headers(direction, major_release, sheet_name.lower())
            pd.DataFrame([row], columns=headers).to_excel(writer, sheet_name=sheet_name, index=False)


def _populate_release_dir(release_dir: Path, *, include_both_directions: bool = True) -> None:
    """Populate ``release_dir`` with metadata, taxonomy, unrelated files, and ``auxillary_files`` workbooks."""
    release_dir.mkdir(parents=True, exist_ok=True)
    with gzip.open(release_dir / "ar53_metadata_r232.tsv.gz", "wt", encoding="utf-8") as fh:
        fh.write("accession\nGB_GCA_000000015.1\n")
    (release_dir / "bac120_metadata_r232.tsv").write_text("accession\nRS_GCF_000000025.1\n", encoding="utf-8")
    with gzip.open(release_dir / "ar53_taxonomy_r232.tsv.gz", "wt", encoding="utf-8") as fh:
        fh.write("GB_GCA_000000015.1\td__Archaea\n")
    (release_dir / "bac120_taxonomy_r232.tsv").write_text("RS_GCF_000000025.1\td__Bacteria\n", encoding="utf-8")

    # unrelated release artifacts that must be ignored
    (release_dir / "MD5SUM").write_text("abc123\n", encoding="utf-8")
    (release_dir / "FILE_DESCRIPTIONS").write_text("desc\n", encoding="utf-8")
    (release_dir / "ar53_r232.tree").write_text("();\n", encoding="utf-8")
    (release_dir / "ar53_metadata_r232.tsv.gz.md5").write_text("abc\n", encoding="utf-8")
    (release_dir / "gtdb_trees.tar.gz").write_bytes(b"tar")
    (release_dir / "extra_subdir").mkdir(exist_ok=True)

    aux_dir = release_dir / AUXILLARY_FILES_DIR
    _write_workbook(aux_dir / "gtdb_vs_ncbi_r232_archaea.xlsx", GTDB_VS)
    if include_both_directions:
        _write_workbook(aux_dir / "ncbi_vs_gtdb_r232_archaea.xlsx", NCBI_VS)


def test_cli_wires_settings_and_runner(tmp_path: Path) -> None:
    """``cli`` is a ``CliRunner`` wired to ``GtdbReleaseSettings`` and ``run_gtdb_release_pipeline``."""
    assert isinstance(cli, CliRunner)
    assert cli.settings_cls is GtdbReleaseSettings
    assert cli.pipeline_fn is run_gtdb_release_pipeline
    assert GtdbReleaseSettings.model_config.get("cli_prog_name") == GTDB_RELEASE_PIPELINE_NAME
    assert GtdbReleaseSettings.dataset_name == GTDB_PIPELINE_NAME
    assert GtdbReleaseSettings.entity_schemas == GTDB_HOOKS_MODULE
    assert GtdbReleaseSettings.transforms_module == GTDB_HOOKS_MODULE
    assert GtdbReleaseSettings.output_schemas_module == GTDB_HOOKS_MODULE

    settings = make_cts_settings(GtdbReleaseSettings, tmp_path, destination=LOCAL_FS, release="232.0")
    assert settings.derived_dir == settings.output_dir / DERIVED_DIR_NAME
    assert settings.release == "232.0"


def test_gtdb_release_settings_all_params_set(
    test_gtdb_release_settings: frozendict[str, Any],
    test_gtdb_release_settings_reconciled: frozendict[str, Any],
) -> None:
    """``GtdbReleaseSettings`` reconciles all explicit field values."""
    settings = GtdbReleaseSettings(**test_gtdb_release_settings)
    check_settings(settings, test_gtdb_release_settings_reconciled)


@pytest.mark.parametrize(
    "field_name",
    list(GtdbReleaseSettings.model_fields),
    ids=list(GtdbReleaseSettings.model_fields),
)
def test_cli_fields_parse_correctly(
    field_name: str,
    test_gtdb_release_settings: frozendict[str, Any],
    test_gtdb_release_settings_reconciled: frozendict[str, Any],
    test_defaults: dict[str, Any],
) -> None:
    """All CLI flags and shortcuts on ``GtdbReleaseSettings`` round-trip without error."""
    assert_cli_field_roundtrips(
        GtdbReleaseSettings,
        field_name,
        test_gtdb_release_settings[field_name],
        test_gtdb_release_settings_reconciled[field_name],
        required={**test_defaults, "release": "232.0"},
    )


@pytest.mark.parametrize(
    "bad_release",
    [
        pytest.param("r232", id="r_prefix"),
        pytest.param("232", id="missing_minor"),
        pytest.param("232.0.1", id="patch_version"),
        pytest.param("", id="empty_string"),
    ],
)
def test_release_field_rejects_invalid_values(tmp_path: Path, bad_release: str) -> None:
    r"""``GtdbReleaseSettings.release`` rejects strings not matching ``^\d+\.\d+$``."""
    with pytest.raises(ValidationError):
        make_cts_settings(GtdbReleaseSettings, tmp_path, destination=LOCAL_FS, release=bad_release)


@pytest.mark.parametrize(
    ("locked_flag", "locked_value"),
    [
        pytest.param("--dataset-name", "custom_dataset", id="dataset_name"),
        pytest.param("--schema-file", "schema.json", id="schema_file"),
        pytest.param("--table-name", "custom_table", id="table_name"),
        pytest.param("--entity-schemas", "some.module", id="entity_schemas"),
        pytest.param("--transforms-module", "some.module", id="transforms_module"),
        pytest.param("--output-schemas-module", "some.module", id="output_schemas_module"),
    ],
)
def test_locked_fields_rejected_on_cli(
    locked_flag: str,
    locked_value: str,
    test_defaults: dict[str, Any],
) -> None:
    """Locked ``ClassVar`` fields on ``GtdbReleaseSettings`` are rejected when passed on the CLI."""
    base = GtdbReleaseSettings(**test_defaults, release="232.0")
    cli_args = [*settings_to_argv(base), locked_flag, locked_value]
    with pytest.raises(SettingsError, match=f"unrecognized arguments: {locked_flag}"):
        CliApp.run(GtdbReleaseSettings, cli_args=cli_args)


def test_discover_release_inputs_classifies_files_and_ignores_unrelated(tmp_path: Path) -> None:
    """``discover_release_inputs`` finds metadata and taxonomy TSVs while ignoring unrelated release files."""
    release_dir = tmp_path / "232.0"
    _populate_release_dir(release_dir)

    discovered = discover_release_inputs(release_dir)
    assert isinstance(discovered, GtdbReleaseInputs)
    assert [Path(p).name for p in discovered.metadata_files] == [
        "ar53_metadata_r232.tsv.gz",
        "bac120_metadata_r232.tsv",
    ]
    assert [Path(p).name for p in discovered.taxonomy_files] == [
        "ar53_taxonomy_r232.tsv.gz",
        "bac120_taxonomy_r232.tsv",
    ]
    assert Path(discovered.auxillary_dir_url).resolve() == (release_dir / AUXILLARY_FILES_DIR).resolve()


@pytest.mark.parametrize(
    ("create_metadata", "create_taxonomy", "expected_match"),
    [
        pytest.param(False, True, "Missing GTDB metadata TSV", id="missing_metadata"),
        pytest.param(True, False, "Missing GTDB taxonomy TSV", id="missing_taxonomy"),
        pytest.param(False, False, "Missing GTDB metadata and taxonomy TSV", id="missing_both"),
    ],
)
def test_discover_release_inputs_missing_required_files_raises(
    tmp_path: Path,
    create_metadata: bool,
    create_taxonomy: bool,
    expected_match: str,
) -> None:
    """``discover_release_inputs`` raises ``FileNotFoundError`` naming missing file categories."""
    release_dir = tmp_path / "232.0"
    release_dir.mkdir()
    if create_metadata:
        (release_dir / "ar53_metadata_r232.tsv.gz").write_bytes(b"meta")
    if create_taxonomy:
        (release_dir / "ar53_taxonomy_r232.tsv.gz").write_bytes(b"tax")

    with pytest.raises(FileNotFoundError, match=expected_match):
        discover_release_inputs(release_dir)


def test_stage_gtdb_release_stages_four_tables_and_ignores_stale_derived(tmp_path: Path) -> None:
    """``stage_gtdb_release`` extracts CSVs into ``derived_dir`` and stages only newly written workbooks."""
    release_dir = tmp_path / "custom_dir_name"
    _populate_release_dir(release_dir)

    derived_dir = tmp_path / "output" / DERIVED_DIR_NAME
    stale_dir = derived_dir / GTDB_VS_NCBI_TABLE / "gtdb_vs_ncbi_r214_archaea.xlsx"
    stale_dir.mkdir(parents=True)
    (stale_dir / "phylum.csv").write_text("stale\n", encoding="utf-8")

    staging_dir = tmp_path / "staging"
    staging_dir.mkdir()

    written = stage_gtdb_release(release_dir, derived_dir, staging_dir, release="232.0")

    assert len(written) == len(RANK_PLURALS) * 2
    assert (derived_dir / GTDB_VS_NCBI_TABLE / "gtdb_vs_ncbi_r232_archaea.xlsx" / "phylum.csv").is_file()
    assert (derived_dir / NCBI_VS_GTDB_TABLE / "ncbi_vs_gtdb_r232_archaea.xlsx" / "species.csv").is_file()

    assert sorted(p.name for p in staging_dir.iterdir()) == sorted(
        [GTDB_METADATA_TABLE, GTDB_TAXONOMY_TABLE, GTDB_VS_NCBI_TABLE, NCBI_VS_GTDB_TABLE]
    )
    assert sorted(p.name for p in (staging_dir / GTDB_METADATA_TABLE).iterdir()) == [
        "ar53_metadata_r232.tsv.gz",
        "bac120_metadata_r232.tsv",
    ]
    assert sorted(p.name for p in (staging_dir / GTDB_TAXONOMY_TABLE).iterdir()) == [
        "ar53_taxonomy_r232.tsv.gz",
        "bac120_taxonomy_r232.tsv",
    ]
    assert [p.name for p in (staging_dir / GTDB_VS_NCBI_TABLE).iterdir()] == ["gtdb_vs_ncbi_r232_archaea.xlsx"]
    assert [p.name for p in (staging_dir / NCBI_VS_GTDB_TABLE).iterdir()] == ["ncbi_vs_gtdb_r232_archaea.xlsx"]
    assert not (staging_dir / GTDB_VS_NCBI_TABLE / "gtdb_vs_ncbi_r214_archaea.xlsx").exists()


@pytest.mark.parametrize(
    ("scenario", "expected_exc", "match"),
    [
        pytest.param("no_aux_dir", FileNotFoundError, "No GTDB/NCBI Excel workbooks found", id="missing_auxillary_dir"),
        pytest.param(
            "missing_ncbi_vs_gtdb", FileNotFoundError, "Missing derived comparison table", id="missing_one_direction"
        ),
        pytest.param("bad_derived_depth", ValueError, "Unexpected derived CSV path", id="unexpected_derived_depth"),
    ],
)
def test_stage_gtdb_release_error_paths(
    tmp_path: Path,
    scenario: str,
    expected_exc: type[Exception],
    match: str,
) -> None:
    """``stage_gtdb_release`` and ``_stage_derived_comparison_dirs`` fail loudly on missing workbooks or invalid paths."""
    release_dir = tmp_path / "232.0"
    derived_dir = tmp_path / "output" / DERIVED_DIR_NAME
    staging_dir = tmp_path / "staging"
    staging_dir.mkdir()

    if scenario == "no_aux_dir":
        _populate_release_dir(release_dir)
        for xlsx in (release_dir / AUXILLARY_FILES_DIR).glob("*.xlsx"):
            xlsx.unlink()
        (release_dir / AUXILLARY_FILES_DIR).rmdir()
        with pytest.raises(expected_exc, match=match):
            stage_gtdb_release(release_dir, derived_dir, staging_dir)
    elif scenario == "missing_ncbi_vs_gtdb":
        _populate_release_dir(release_dir, include_both_directions=False)
        with pytest.raises(expected_exc, match=match):
            stage_gtdb_release(release_dir, derived_dir, staging_dir)
    else:
        derived_dir.mkdir(parents=True)
        shallow_csv = derived_dir / "shallow.csv"
        shallow_csv.write_text("a\n1\n", encoding="utf-8")
        with pytest.raises(expected_exc, match=match):
            _stage_derived_comparison_dirs([str(shallow_csv)], derived_dir, staging_dir)


def test_link_or_copy_falls_back_on_oserror(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """``_link_or_copy_file`` and ``_link_or_copy_dir`` fall back to copying when symlinks raise ``OSError``."""
    src_file = tmp_path / "src.tsv"
    src_file.write_text("col\nval\n", encoding="utf-8")
    src_dir = tmp_path / "src_dir"
    src_dir.mkdir()
    (src_dir / "phylum.csv").write_text("a\n1\n", encoding="utf-8")

    def _fail_symlink(self: Path, target: str | Path, target_is_directory: bool = False) -> None:
        del self, target, target_is_directory
        msg = "symlinks disabled"
        raise OSError(msg)

    monkeypatch.setattr(Path, "symlink_to", _fail_symlink)

    dst_file = tmp_path / "dst.tsv"
    dst_dir = tmp_path / "dst_dir"
    _link_or_copy_file(src_file, dst_file)
    _link_or_copy_dir(src_dir, dst_dir)

    assert not dst_file.is_symlink()
    assert dst_file.read_text(encoding="utf-8") == "col\nval\n"
    assert not dst_dir.is_symlink()
    assert (dst_dir / "phylum.csv").read_text(encoding="utf-8") == "a\n1\n"


def test_build_gtdb_settings_forwards_fields_with_staging_input_dir(
    tmp_path: Path,
    test_gtdb_release_settings: frozendict[str, Any],
) -> None:
    """``build_gtdb_settings`` forwards all ``GtdbSettings`` fields and replaces ``input_dir`` with ``staging_dir``."""
    release_settings = GtdbReleaseSettings(**test_gtdb_release_settings)
    staging_dir = tmp_path / "staging"
    staging_dir.mkdir()

    gtdb_settings = build_gtdb_settings(release_settings, staging_dir)
    assert isinstance(gtdb_settings, GtdbSettings)
    assert gtdb_settings.input_dir == str(staging_dir.resolve())
    for field_name in GtdbSettings.model_fields:
        if field_name != "input_dir":
            assert getattr(gtdb_settings, field_name) == getattr(release_settings, field_name)
