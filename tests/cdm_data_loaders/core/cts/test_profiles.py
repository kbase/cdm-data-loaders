"""Unit tests for ``cdm_data_loaders.core.cts.profiles``."""

import pytest
from pydantic import ValidationError

from cdm_data_loaders.core.cts.profiles import (
    CTS_ARG_VALUE_MAX_LEN,
    CTS_ARG_VALUE_RE,
    INGEST_PROFILES,
    IngestProfile,
    IngestType,
    encode_cts_file_glob,
    get_ingest_profile,
    is_valid_cts_arg,
)
from cdm_data_loaders.core.fields import normalize_relative_file_glob


@pytest.mark.parametrize("profile_name", sorted(INGEST_PROFILES))
def test_ingest_profiles_registry_has_valid_entries(profile_name: str) -> None:
    """Every registered ingest profile resolves by name and exposes a non-empty CTS-safe default glob."""
    profile = get_ingest_profile(profile_name)
    assert profile.name == profile_name
    encoded = encode_cts_file_glob(profile.default_file_glob)
    assert CTS_ARG_VALUE_RE.fullmatch(encoded) is not None


def test_get_ingest_profile_rejects_unknown_name() -> None:
    """Raise ValueError listing available ingest types when an unknown name is requested."""
    with pytest.raises(ValueError, match="Unknown ingest type 'missing_type'"):
        get_ingest_profile("missing_type")


@pytest.mark.parametrize(
    ("raw_glob", "expected_encoded"),
    [
        pytest.param("**/*.xml.gz", "__GLOBSTAR__/__STAR__.xml.gz", id="globstar-and-star"),
        pytest.param("batch_?.csv", "batch___QMARK__.csv", id="question-mark"),
        pytest.param("part_[0-9].tsv", "part___LBRACK__0-9__RBRACK__.tsv", id="character-class"),
        pytest.param("data_[!a].xml", "data___LBRACK____BANG__a__RBRACK__.xml", id="negated-class"),
    ],
)
def test_encode_cts_file_glob_roundtrips_with_field_decoder(
    raw_glob: str,
    expected_encoded: str,
) -> None:
    """Encode glob wildcards to CTS tokens that match CTS regex and decode back to the original glob."""
    encoded = encode_cts_file_glob(raw_glob)
    assert encoded == expected_encoded
    assert CTS_ARG_VALUE_RE.fullmatch(encoded) is not None
    assert normalize_relative_file_glob(encoded) == raw_glob


def test_encode_cts_file_glob_rejects_disallowed_whitespace() -> None:
    """Raise ValueError when an encoded glob contains spaces disallowed by CTS."""
    with pytest.raises(ValueError, match="disallowed by CTS"):
        encode_cts_file_glob("my files/*.xml")


@pytest.mark.parametrize(
    ("arg", "expected"),
    [
        pytest.param("pipeline", True, id="arg-value-word"),
        pytest.param("/input_dir", True, id="arg-value-mount-path"),
        pytest.param("/app/logger_config.json", True, id="arg-value-config-path"),
        pytest.param("__GLOBSTAR__/__STAR__.xml.gz", True, id="arg-value-encoded-glob"),
        pytest.param("-p", True, id="short-flag"),
        pytest.param("--input-dir", True, id="long-flag"),
        pytest.param("--file-glob=", True, id="trailing-equals-flag"),
        pytest.param("--flag=value", False, id="inline-equals-rejected"),
        pytest.param("-x=y", False, id="short-inline-equals-rejected"),
        pytest.param("", False, id="empty-rejected"),
        pytest.param("-", False, id="single-dash-rejected"),
        pytest.param("a b", False, id="space-rejected"),
        pytest.param("foo;rm", False, id="semicolon-rejected"),
        pytest.param("a" * (CTS_ARG_VALUE_MAX_LEN + 1), False, id="over-max-len-rejected"),
    ],
)
def test_is_valid_cts_arg(arg: str, *, expected: bool) -> None:
    """Validate literal arguments and flags against CTS regex and length rules."""
    assert is_valid_cts_arg(arg) is expected


@pytest.mark.parametrize(
    ("bad_glob", "match"),
    [
        pytest.param("../escape.xml", "relative file pattern", id="parent-traversal"),
        pytest.param("/abs/*.xml", "relative file pattern", id="absolute-path"),
        pytest.param("   ", "at least 1 character", id="whitespace-only"),
    ],
)
def test_ingest_profile_rejects_invalid_default_file_glob(bad_glob: str, match: str) -> None:
    """Reject invalid or blank default_file_glob values on IngestProfile construction."""
    with pytest.raises(ValidationError, match=match):
        IngestProfile(name=IngestType.XSV, cli_command="xsv", default_file_glob=bad_glob)
