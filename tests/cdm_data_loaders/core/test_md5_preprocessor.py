"""Unit tests for ``cdm_data_loaders.core.md5_preprocessor``."""

import gzip
from pathlib import Path
from typing import Final
from unittest.mock import patch

import pytest

from cdm_data_loaders.core.file_items import as_file_item
from cdm_data_loaders.core.md5_preprocessor import (
    FILE_PREPROCESSORS,
    validate_md5_sidecar,
)
from cdm_data_loaders.core.preprocessors import FilePreprocessError
from cdm_data_loaders.utils.checksums import new_hasher
from tests.helpers.fs_backends import FsBackend

SAMPLE_DIGEST: Final[str] = "d41d8cd98f00b204e9800998ecf8427e"


def _md5_hex(data: bytes) -> str:
    """Compute the MD5 hex digest of ``data``.

    :param data: raw byte sequence
    :type data: bytes
    :return: lowercase MD5 hex digest
    :rtype: str
    """
    hasher = new_hasher("md5")
    hasher.update(data)
    return hasher.hexdigest()


@pytest.mark.parametrize(
    "sidecar_template",
    [
        pytest.param("MD5(sample.xml.gz)= {digest}\n", id="bsd-format"),
        pytest.param("{digest}  sample.xml.gz\n", id="gnu-format"),
        pytest.param("{digest}\n", id="bare-format"),
    ],
)
def test_validate_md5_sidecar_pass_any_backend(
    fs_backend: FsBackend,
    sidecar_template: str,
) -> None:
    """Hash raw compressed .xml.gz bytes and validate against the .md5 sidecar across backends."""
    compressed_bytes = gzip.compress(b"<PubmedArticleSet><PubmedArticle/></PubmedArticleSet>", mtime=0)
    digest = _md5_hex(compressed_bytes)
    fs_backend.put("sub/sample.xml.gz", compressed_bytes)
    fs_backend.put("sub/sample.xml.gz.md5", sidecar_template.format(digest=digest).encode("utf-8"))

    items = fs_backend.file_items(file_glob="**/*.xml.gz")
    assert len(items) == 1
    validated = validate_md5_sidecar(items[0])
    assert validated is items[0]
    assert list(FILE_PREPROCESSORS) == [validate_md5_sidecar]


def test_validate_md5_sidecar_fail_missing_sidecar(fs_backend: FsBackend) -> None:
    """Raise FilePreprocessError when the accompanying .md5 file does not exist."""
    fs_backend.put("sample.xml.gz", gzip.compress(b"<root/>", mtime=0))
    items = fs_backend.file_items(file_glob="*.xml.gz")
    assert len(items) == 1

    with pytest.raises(FilePreprocessError, match=r"Missing MD5 sidecar file for sample\.xml\.gz"):
        validate_md5_sidecar(items[0])


def test_validate_md5_sidecar_fail_mismatch(fs_backend: FsBackend) -> None:
    """Raise FilePreprocessError when the computed MD5 does not match the sidecar digest."""
    compressed_bytes = gzip.compress(b"<root>actual</root>", mtime=0)
    actual_digest = _md5_hex(compressed_bytes)
    wrong_digest = "0" * 32
    fs_backend.put("sample.xml.gz", compressed_bytes)
    fs_backend.put("sample.xml.gz.md5", f"MD5(sample.xml.gz)= {wrong_digest}\n".encode())
    items = fs_backend.file_items(file_glob="*.xml.gz")

    with pytest.raises(
        FilePreprocessError,
        match=rf"MD5 mismatch for sample\.xml\.gz: expected {wrong_digest}, got {actual_digest}",
    ):
        validate_md5_sidecar(items[0])


def test_validate_md5_sidecar_fail_oserror_reading_sidecar(fs_backend: FsBackend) -> None:
    """Wrap non-FileNotFoundError OSErrors in FilePreprocessError."""
    fs_backend.put("sample.xml.gz", gzip.compress(b"<root/>", mtime=0))
    file_item = fs_backend.file_items(file_glob="*.xml.gz")[0]

    with (
        patch.object(file_item.fsspec, "open", side_effect=PermissionError("permission denied")),
        pytest.raises(
            FilePreprocessError,
            match=r"Failed to read MD5 sidecar file for sample\.xml\.gz: permission denied",
        ),
    ):
        validate_md5_sidecar(file_item)


@pytest.mark.parametrize(
    ("sidecar_bytes", "expected_match"),
    [
        pytest.param(b"", r"Empty MD5 sidecar file for sample\.xml\.gz", id="empty-sidecar"),
        pytest.param(b"not-a-digest\n", r"Invalid MD5 sidecar content for sample\.xml\.gz", id="malformed-sidecar"),
    ],
)
def test_validate_md5_sidecar_fail_invalid_sidecar(
    fs_backend: FsBackend,
    sidecar_bytes: bytes,
    expected_match: str,
) -> None:
    """Raise FilePreprocessError when the accompanying .md5 sidecar is empty or malformed."""
    fs_backend.put("sample.xml.gz", gzip.compress(b"<root/>", mtime=0))
    fs_backend.put("sample.xml.gz.md5", sidecar_bytes)
    items = fs_backend.file_items(file_glob="*.xml.gz")

    with pytest.raises(FilePreprocessError, match=expected_match):
        validate_md5_sidecar(items[0])


def test_validate_md5_sidecar_opens_sidecar_utf8_and_raw_stream_uncompressed(tmp_path: Path) -> None:
    """validate_md5_sidecar opens sidecar as UTF-8 text and raw stream as uncompressed binary."""
    gz_path = tmp_path / "sample.xml.gz"
    raw = gzip.compress(b"<root/>", mtime=0)
    gz_path.write_bytes(raw)
    (tmp_path / "sample.xml.gz.md5").write_text(f"{_md5_hex(raw)}  sample.xml.gz\n", encoding="utf-8")
    file_item = as_file_item(gz_path)

    with (
        patch.object(file_item.fsspec, "open", wraps=file_item.fsspec.open) as mock_fs_open,
        patch.object(file_item, "open", wraps=file_item.open) as mock_item_open,
    ):
        validate_md5_sidecar(file_item)

    assert mock_fs_open.call_args_list[0].kwargs == {"mode": "rt", "encoding": "utf-8"}
    assert mock_item_open.call_args.kwargs == {"mode": "rb", "compression": "disable"}
