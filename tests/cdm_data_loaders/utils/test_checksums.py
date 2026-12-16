"""Tests for utils.checksums module — hashlib and CRC64/NVME checksum utilities."""

import base64
import copy
import hashlib
from collections.abc import Callable, Generator
from io import BytesIO
from pathlib import Path, PurePosixPath
from typing import Any, Final

import pytest
import requests
from _pytest.mark.structures import ParameterSet
from awscrt.checksums import crc64nvme as _crc64nvme
from pydantic import ValidationError

from cdm_data_loaders.core.preprocessors import FilePreprocessError
from cdm_data_loaders.utils.checksums import (
    EXTRA_ALGORITHMS,
    ChecksumEntry,
    Crc64NvmeHasher,
    Hasher,
    HashingReader,
    compute_file_checksum,
    compute_stream_checksum,
    finalize_digest,
    new_hasher,
    open_hashing_writer,
    parse_md5_checksums_file,
    parse_md5_sidecar,
    validate_checksum_fn,
    verify_hasher_digest,
    verify_stream_checksum,
)

TEST_ECHO_URL: Final[str] = "https://httpbin.org/bytes/1024"  # deterministic-size real
EXPECTED_ECHO_BYTES: Final[int] = 1024
SEEK_OFFSET: Final[int] = 5


TEST_DATASETS: Final[list[ParameterSet]] = [
    pytest.param(b"", id="empty"),
    pytest.param(b"Hello, world!", id="small"),
    pytest.param(b"x" * (2 * (1 << 20) + 123), id="multi-chunk"),
]
TEXT_TRANSFORMATIONS: Final[list[ParameterSet]] = [
    pytest.param(lambda x: x, id="identity"),
    pytest.param(lambda x: x.lower(), id="lower"),
    pytest.param(lambda x: x.upper(), id="upper"),
    pytest.param(lambda x: x.capitalize(), id="capitalize"),
    pytest.param(lambda x: x.title().swapcase(), id="togglecase"),
]

HASHLIB_ALGORITHMS: Final[list[str]] = [
    "sha1",
    "sha224",
    "sha256",
    "sha384",
    "sha512",
    "sha3_224",
    "sha3_256",
    "sha3_384",
    "sha3_512",
    "blake2b",
    "blake2s",
    "md5",
]
UNSUPPORTED_ALGORITHMS: Final[list[str]] = [
    "",
    "banana",
    "shake_128",
    "shake_256",
    "shake_n_vac",
]


@pytest.fixture
def requests_session() -> Generator[requests.Session, Any]:
    """A requests session."""
    with requests.Session() as s:
        yield s


"""Completely crap test for the EXTRA_ALGORITHMS constant"""


def test_extra_algorithms_pass_contains_only_crc64nvme() -> None:
    """EXTRA_ALGORITHMS is exactly the set of algorithms handled outside hashlib."""
    assert frozenset({"crc64nvme"}) == EXTRA_ALGORITHMS


"""Tests for the ChecksumEntry model"""


def test_checksumentry_pass_construction_and_fields() -> None:
    """ChecksumEntry stores algorithm and value exactly as provided."""
    entry = ChecksumEntry(algorithm="sha256", value="flash_gordon")
    assert entry.algorithm == "sha256"
    assert entry.value == "flash_gordon"


@pytest.mark.parametrize(
    ("other", "expected_equal"),
    [
        pytest.param(ChecksumEntry(algorithm="sha256", value="flash_gordon"), True, id="same-fields"),
        pytest.param(ChecksumEntry(algorithm="md5", value="flash_gordon"), False, id="different-algorithm"),
        pytest.param(ChecksumEntry(algorithm="sha256", value="ming"), False, id="different-value"),
    ],
)
def test_checksumentry_pass_equality(other: ChecksumEntry, expected_equal: bool) -> None:
    """Two ChecksumEntry instances with the same fields compare equal; differing fields compare unequal."""
    entry = ChecksumEntry(algorithm="sha256", value="flash_gordon")
    assert (entry == other) is expected_equal


def test_checksumentry_pass_hashable() -> None:
    """ChecksumEntry instances are hashable and usable in sets/dict keys, as implied by frozen=True."""
    a = ChecksumEntry(algorithm="sha256", value="flash_gordon")
    b = ChecksumEntry(algorithm="sha256", value="flash_gordon")
    assert hash(a) == hash(b)
    assert len({a, b}) == 1


def test_checksumentry_fail_frozen_immutable() -> None:
    """Mutating an existing field on a ChecksumEntry raises ValidationError."""
    entry = ChecksumEntry(algorithm="sha256", value="flash_gordon")
    with pytest.raises(ValidationError, match="Instance is frozen"):
        entry.algorithm = "md5"  # type: ignore[misc]


def test_checksumentry_fail_frozen_prevents_new_attributes() -> None:
    """The frozen model rejects extra attributes both at construction and on assignment."""
    entry = ChecksumEntry(algorithm="sha256", value="flash_gordon")
    with pytest.raises(ValidationError):
        entry.extra = "not allowed"  # type: ignore[attr-defined]
    with pytest.raises(ValidationError, match="Extra inputs are not permitted"):
        ChecksumEntry(algorithm="sha256", value="flash_gordon", extra="not allowed")  # type: ignore[call-arg]


"""Tests of new_hasher"""


@pytest.mark.parametrize("transformation", TEXT_TRANSFORMATIONS)
def test_new_hasher_pass_returns_hashlib_object_for_standard_algorithm(transformation: Callable) -> None:
    """new_hasher returns a hashlib-backed object whose digest matches hashlib directly."""
    h: Hasher = new_hasher(transformation("sha256"))
    assert isinstance(h, Hasher)
    assert not isinstance(h, Crc64NvmeHasher)
    assert h.hexdigest() == hashlib.sha256(b"").hexdigest()


@pytest.mark.parametrize("transformation", TEXT_TRANSFORMATIONS)
def test_new_hasher_pass_returns_crc64nvme_hasher(transformation: Callable) -> None:
    """new_hasher returns a Crc64NvmeHasher instance for the 'crc64nvme' algorithm."""
    h: Hasher = new_hasher(transformation("crc64nvme"))
    assert isinstance(h, Crc64NvmeHasher)
    assert isinstance(h, Hasher)


@pytest.mark.parametrize("transformation", TEXT_TRANSFORMATIONS)
@pytest.mark.parametrize("algorithm", UNSUPPORTED_ALGORITHMS)
def test_new_hasher_fail_unsupported_algorithm(algorithm: str, transformation: Callable) -> None:
    """new_hasher raises ValueError for an unsupported algorithm name."""
    with pytest.raises(ValueError, match="not supported"):
        new_hasher(transformation(algorithm))


@pytest.mark.parametrize("transformation", TEXT_TRANSFORMATIONS)
def test_new_hasher_fail_crc64nvme_include_extras_false(transformation: Callable) -> None:
    """new_hasher raises ValueError for the 'crc64nvme' algorithm when include_extras is False."""
    with pytest.raises(ValueError, match="not supported"):
        new_hasher(transformation("crc64nvme"), include_extras=False)


"""Tests for the Hasher Protocol"""


def test_hasher_protocol_fail_object_without_required_methods() -> None:
    """An object lacking update()/hexdigest() does not satisfy the Hasher protocol."""

    class NotAHasher:
        pass

    assert not isinstance(NotAHasher(), Hasher)


def test_hasher_protocol_pass_custom_duck_typed_object() -> None:
    """Any object exposing update() and hexdigest(), regardless of implementation, satisfies Hasher."""

    class CustomHasher:
        def update(self, data: bytes) -> None:
            pass

        def hexdigest(self) -> str:
            return "custom"

    assert isinstance(CustomHasher(), Hasher)


"""Tests of the Crc64NvmeHasher class"""


def test_crc64nvmehasher_pass_incremental_matches_single_shot() -> None:
    """Feeding data to Crc64NvmeHasher in small chunks matches a single update() call."""
    data: bytes = b"abcdefgh" * 1000
    incremental = Crc64NvmeHasher()
    for i in range(0, len(data), 7):
        incremental.update(data[i : i + 7])
    single = Crc64NvmeHasher()
    single.update(data)
    assert incremental.hexdigest() == single.hexdigest()
    assert incremental.b64digest() == single.b64digest()


def test_crc64nvmehasher_pass_digest_hexdigest_b64digest_consistent() -> None:
    """digest(), hexdigest(), and b64digest() are all consistent representations of the same value."""
    h = Crc64NvmeHasher()
    h.update(b"hello world")
    assert h.hexdigest() == h.digest().hex()
    assert h.b64digest() == base64.b64encode(h.digest()).decode()


def test_crc64nvmehasher_pass_empty_input_is_zero() -> None:
    """An unmodified Crc64NvmeHasher digests to eight zero bytes."""
    h = Crc64NvmeHasher()
    assert h.digest() == (0).to_bytes(8, "big")


def test_crc64nvmehasher_pass_update_returns_none() -> None:
    """update() returns None; the Hasher Protocol's `-> object` signature only requires this to be compatible."""
    h = Crc64NvmeHasher()
    assert h.update(b"data") is None


"""Tests for compute_file_checksum"""


@pytest.mark.parametrize("algorithm", HASHLIB_ALGORITHMS)
@pytest.mark.parametrize("transformation", TEXT_TRANSFORMATIONS)
@pytest.mark.parametrize("content", TEST_DATASETS)
def test_compute_file_checksum_pass_hashlib_algorithm_matches_hashlib(
    tmp_path: Path, algorithm: str, transformation: Callable, content: bytes
) -> None:
    """compute_file_checksum matches hashlib's own digest for supported hashlib algorithms."""
    file_path = tmp_path / "data.bin"
    file_path.write_bytes(content)
    expected = hashlib.new(algorithm, content).hexdigest()
    assert compute_file_checksum(file_path, transformation(algorithm)) == expected


@pytest.mark.parametrize("transformation", TEXT_TRANSFORMATIONS)
@pytest.mark.parametrize("content", TEST_DATASETS)
def test_compute_file_checksum_pass_crc64nvme_matches_direct_computation(
    tmp_path: Path, content: bytes, transformation: Callable
) -> None:
    """compute_file_checksum's crc64nvme result matches folding crc64nvme over the content directly.

    Relies on crc64nvme being a proper incremental CRC, i.e. chunk-boundary-independent.
    """
    file_path = tmp_path / "data.bin"
    file_path.write_bytes(content)
    expected_crc = _crc64nvme(content, 0)
    expected = base64.b64encode(expected_crc.to_bytes(8, byteorder="big")).decode()
    assert compute_file_checksum(file_path, transformation("crc64nvme")) == expected


@pytest.mark.parametrize("transformation", TEXT_TRANSFORMATIONS)
@pytest.mark.parametrize("algorithm", UNSUPPORTED_ALGORITHMS)
def test_compute_file_checksum_fail_unsupported_algorithm(
    tmp_path: Path, algorithm: str, transformation: Callable
) -> None:
    """An unsupported algorithm name, including shake* variants, raises ValueError before any file I/O happens."""
    file_path = tmp_path / "data.bin"
    file_path.write_bytes(b"content")
    with pytest.raises(ValueError, match="not supported"):
        compute_file_checksum(file_path, transformation(algorithm))


@pytest.mark.parametrize("path_type", [str, Path])
def test_compute_file_checksum_pass_accepts_str_or_path(tmp_path: Path, path_type: type) -> None:
    """compute_file_checksum accepts both str and Path arguments for the file location."""
    file_path = tmp_path / "data.bin"
    file_path.write_bytes(b"content")
    expected = hashlib.sha256(b"content").hexdigest()
    assert compute_file_checksum(path_type(file_path), "sha256") == expected


def test_compute_file_checksum_fail_missing_file(tmp_path: Path) -> None:
    """A nonexistent file path raises FileNotFoundError rather than being silently ignored."""
    missing_path = tmp_path / "does_not_exist.bin"
    with pytest.raises(FileNotFoundError, match="No such file or directory"):
        compute_file_checksum(missing_path, "sha256")


def test_compute_file_checksum_fail_directory_path(tmp_path: Path) -> None:
    """Passing a directory path raises IsADirectoryError instead of being silently mishandled."""
    with pytest.raises(IsADirectoryError, match="Is a directory"):
        compute_file_checksum(tmp_path, "sha256")


@pytest.mark.parametrize("size", [(1 << 20) - 1, 1 << 20, (1 << 20) + 1])
def test_compute_file_checksum_pass_chunk_boundary_sizes(tmp_path: Path, size: int) -> None:
    """Files whose size lands exactly on the internal 1 MiB read-chunk boundary hash correctly."""
    file_path: Path = tmp_path / "data.bin"
    content: bytes = b"y" * size
    file_path.write_bytes(content)
    assert compute_file_checksum(file_path, "sha256") == hashlib.sha256(content).hexdigest()


@pytest.mark.parametrize("size", [(1 << 20) - 1, 1 << 20, (1 << 20) + 1])
def test_compute_file_checksum_pass_crc64nvme_chunk_boundary_sizes(tmp_path: Path, size: int) -> None:
    """crc64nvme checksums remain correct for files whose size lands exactly on the internal 1 MiB read-chunk boundary."""
    file_path = tmp_path / "data.bin"
    content = b"z" * size
    file_path.write_bytes(content)
    expected_crc = _crc64nvme(content, 0)
    expected = base64.b64encode(expected_crc.to_bytes(8, byteorder="big")).decode()
    assert compute_file_checksum(file_path, "crc64nvme") == expected


"""Tests for validate_checksum_fn"""


@pytest.mark.parametrize("algorithm", HASHLIB_ALGORITHMS)
@pytest.mark.parametrize("transformation", TEXT_TRANSFORMATIONS)
def test_validate_checksum_fn_pass_supported_algorithm(algorithm: str, transformation: Callable) -> None:
    """Supported hashlib algorithms are accepted and returned lowercased."""
    assert validate_checksum_fn(transformation(algorithm)) == algorithm.lower()


@pytest.mark.parametrize("transformation", TEXT_TRANSFORMATIONS)
@pytest.mark.parametrize("algorithm", UNSUPPORTED_ALGORITHMS)
def test_validate_checksum_fn_fail_unsupported_algorithm(algorithm: str, transformation: Callable) -> None:
    """Unsupported algorithm names raise ValueError."""
    with pytest.raises(ValueError, match="not supported"):
        validate_checksum_fn(transformation(algorithm))


@pytest.mark.parametrize("transformation", TEXT_TRANSFORMATIONS)
def test_validate_checksum_fn_pass_crc64nvme_case_insensitive(transformation: Callable) -> None:
    """crc64nvme is recognised regardless of case, same as hashlib algorithm names."""
    assert validate_checksum_fn(transformation("crc64nvme")) == "crc64nvme"


@pytest.mark.parametrize("algorithm", HASHLIB_ALGORITHMS)
@pytest.mark.parametrize("transformation", TEXT_TRANSFORMATIONS)
def test_validate_checksum_fn_pass_supported_algorithm_include_extras_false(
    algorithm: str, transformation: Callable
) -> None:
    """Supported hashlib algorithms are accepted and returned lowercased with include_extras=False."""
    assert validate_checksum_fn(transformation(algorithm), include_extras=False) == algorithm.lower()


@pytest.mark.parametrize("transformation", TEXT_TRANSFORMATIONS)
def test_validate_checksum_fn_fail_crc64nvme_include_extras_false(transformation: Callable) -> None:
    """Unsupported algorithm names raise ValueError."""
    with pytest.raises(ValueError, match="not supported"):
        validate_checksum_fn(transformation("crc64nvme"), include_extras=False)


"""Tests for the HashingReader class"""


@pytest.mark.parametrize("data", [b"", b"hello world", b"x" * 5000])
def test_hashingreader_pass_hexdigest_matches_hashlib(data: bytes) -> None:
    """Reading all bytes through HashingReader produces the same digest as hashing directly."""
    reader = HashingReader(BytesIO(data), "sha256")
    read_data = reader.read(-1)
    assert read_data == data
    assert reader.hexdigest() == hashlib.sha256(data).hexdigest()


def test_hashingreader_pass_incremental_reads_accumulate_hash() -> None:
    """Multiple small reads update the running hash the same way as one big read."""
    data = b"a" * 10 + b"b" * 10 + b"c" * 10
    reader = HashingReader(BytesIO(data), "md5")
    chunks = [reader.read(10) for _ in range(3)]
    assert b"".join(chunks) == data
    assert reader.hexdigest() == hashlib.md5(data).hexdigest()  # noqa: S324


def test_hashingreader_fail_unsupported_algorithm() -> None:
    """Constructing a HashingReader with an unsupported algorithm raises ValueError."""
    with pytest.raises(ValueError, match="not supported"):
        HashingReader(BytesIO(b"data"), "not_a_real_algorithm")


def test_hashingreader_pass_proxies_unknown_attributes() -> None:
    """Attributes not defined on HashingReader are proxied through to the wrapped object."""
    raw = BytesIO(b"data")
    reader = HashingReader(raw, "md5")
    assert reader.tell() == raw.tell()


def test_hashingreader_fail_proxies_missing_attribute() -> None:
    """Accessing an attribute that exists on neither wrapper nor wrapped object raises AttributeError."""
    reader = HashingReader(BytesIO(b"data"), "md5")
    with pytest.raises(AttributeError, match="object has no attribute 'not_a_real_attribute'"):
        _ = reader.not_a_real_attribute


def test_hashingreader_pass_crc64nvme_b64digest_and_hexdigest_output() -> None:
    """HashingReader.b64digest() for crc64nvme returns S3's base64 ChecksumCRC64NVME format."""
    data = b"some bytes"
    reader = HashingReader(BytesIO(data), "crc64nvme")
    reader.read(-1)
    expected_crc: int = _crc64nvme(data, 0)
    # hexdigest returns the hex form
    hexpected = expected_crc.to_bytes(8, "big").hex()
    assert reader.hexdigest() == hexpected
    # b64digest returns S3's base64 form
    expected = base64.b64encode(expected_crc.to_bytes(8, byteorder="big")).decode()
    assert reader.b64digest() == expected


def test_hashingreader_fail_b64digest_unsupported_for_hashlib_algorithm() -> None:
    """b64digest() raises AttributeError for algorithms whose hasher doesn't implement it."""
    reader = HashingReader(BytesIO(b"data"), "sha256")
    with pytest.raises(AttributeError, match="object has no attribute 'b64digest'"):
        reader.b64digest()


def test_hashingreader_fail_getattr_before_init_does_not_recurse() -> None:
    """Accessing _raw/_hash before __init__ has run raises AttributeError, not RecursionError."""
    reader = HashingReader.__new__(HashingReader)
    with pytest.raises(AttributeError, match="object has no attribute '_raw'"):
        _ = reader.tell()  # any proxied access forces lookup of self._raw first


def test_hashingreader_pass_copy_does_not_recurse() -> None:
    """copy.copy on a HashingReader does not trigger infinite recursion via __getattr__."""
    reader = HashingReader(BytesIO(b"data"), "md5")
    duplicate = copy.copy(reader)
    assert duplicate.hexdigest() == reader.hexdigest()


def test_hashingreader_pass_proxies_method_with_arguments() -> None:
    """Proxied methods that take arguments (not just no-arg attributes) work through __getattr__."""
    raw = BytesIO(b"0123456789")
    reader = HashingReader(raw, "md5")
    reader.seek(SEEK_OFFSET)
    assert raw.tell() == SEEK_OFFSET


def test_hashingreader_fail_context_manager_not_supported() -> None:
    """Dunder methods aren't proxied, so `with` doesn't work even though the wrapped object supports it."""
    reader = HashingReader(BytesIO(b"data"), "md5")
    with pytest.raises(TypeError, match="object does not support the context manager protocol"), reader:  # pyright: ignore[reportGeneralTypeIssues]
        pass


def test_hashingreader_pass_read_amt_zero_returns_empty_and_does_not_change_hash() -> None:
    """Reading zero bytes returns an empty chunk and leaves the running hash unchanged."""
    reader = HashingReader(BytesIO(b"data"), "md5")
    assert reader.read(0) == b""
    assert reader.hexdigest() == hashlib.md5(b"").hexdigest()  # noqa: S324


def test_hashingreader_fail_readline_bypasses_hashing() -> None:
    """readline() is proxied directly to the wrapped object and does NOT update the running hash.

    Documents a real gotcha: only read() is intercepted, so callers using
    readline()/readlines()/iteration will silently get an incomplete/incorrect digest.
    """
    data = b"line one\nline two\n"
    reader = HashingReader(BytesIO(data), "sha256")
    line = reader.readline()
    assert line == b"line one\n"
    # hash was NOT updated by readline(), so it still reflects zero bytes read
    assert reader.hexdigest() == hashlib.sha256(b"").hexdigest()


def test_hashingreader_pass_read_default_argument_reads_all() -> None:
    """Calling read() with no arguments reads all remaining data, same as read(-1)."""
    data = b"hello world"
    reader = HashingReader(BytesIO(data), "sha256")
    assert reader.read() == data
    assert reader.hexdigest() == hashlib.sha256(data).hexdigest()


def test_hashingreader_pass_progressive_digest_reflects_partial_reads() -> None:
    """hexdigest() can be called mid-stream, reflecting only bytes read so far, and updates with each subsequent read."""
    data = b"abcdefghij"
    reader = HashingReader(BytesIO(data), "sha256")
    first_half = reader.read(5)
    assert reader.hexdigest() == hashlib.sha256(first_half).hexdigest()
    second_half = reader.read(5)
    assert reader.hexdigest() == hashlib.sha256(first_half + second_half).hexdigest()


def test_hashingreader_pass_repeated_reads_past_eof_are_idempotent() -> None:
    """Once the wrapped stream is exhausted, further read() calls return empty bytes and leave the hash unchanged."""
    data = b"data"
    reader = HashingReader(BytesIO(data), "sha256")
    reader.read(-1)
    digest_after_exhaustion = reader.hexdigest()
    assert reader.read(-1) == b""
    assert reader.read(10) == b""
    assert reader.hexdigest() == digest_after_exhaustion == hashlib.sha256(data).hexdigest()


@pytest.mark.vcr
def test_hashing_reader_reads_real_http_response(requests_session: requests.Session) -> None:
    """HashingReader should stream and hash a real HTTP response body correctly."""
    resp = requests_session.get(TEST_ECHO_URL, stream=True)
    resp.raw.decode_content = True

    hasher = HashingReader(resp.raw, "sha256")
    body = hasher.read(-1)

    assert len(body) == EXPECTED_ECHO_BYTES
    # sanity check: hash is deterministic and matches recomputation
    assert hasher.hexdigest() == hashlib.sha256(body).hexdigest()


@pytest.mark.vcr
def test_hashing_reader_handles_chunked_real_response(requests_session: requests.Session) -> None:
    """Hash computed via chunked reads must match hash from a single full read of the same cassette."""
    resp = requests_session.get(TEST_ECHO_URL, stream=True)
    resp.raw.decode_content = True

    hasher = HashingReader(resp.raw, "sha256")
    chunks = []
    while chunk := hasher.read(128):
        chunks.append(chunk)

    assert hasher.hexdigest() == hashlib.sha256(b"".join(chunks)).hexdigest()


@pytest.mark.vcr
def test_hashing_reader_handles_real_gzip_response(requests_session: requests.Session) -> None:
    """A real gzip-encoded response should be transparently decoded before hashing."""
    resp = requests_session.get("https://httpbin.org/gzip", stream=True)
    resp.raw.decode_content = True

    hasher = HashingReader(resp.raw, "sha256")
    body = hasher.read(-1)

    assert b'"gzipped": true' in body


SAMPLE_DIGEST: Final[str] = "d41d8cd98f00b204e9800998ecf8427e"


@pytest.mark.parametrize(
    ("content", "expected"),
    [
        pytest.param(
            f"MD5(pubmed26n0001.xml.gz)= {SAMPLE_DIGEST}\n",
            SAMPLE_DIGEST,
            id="ncbi-bsd-format",
        ),
        pytest.param(
            f"\n  MD5 ( pubmed26n0001.xml.gz ) = {SAMPLE_DIGEST.upper()}  \n",
            SAMPLE_DIGEST,
            id="ncbi-bsd-uppercase-and-whitespace",
        ),
        pytest.param(
            f"{SAMPLE_DIGEST}  pubmed26n0001.xml.gz\n",
            SAMPLE_DIGEST,
            id="gnu-md5sum-two-spaces",
        ),
        pytest.param(
            f"{SAMPLE_DIGEST} *pubmed26n0001.xml.gz\n",
            SAMPLE_DIGEST,
            id="gnu-md5sum-binary-star",
        ),
        pytest.param(
            f"  {SAMPLE_DIGEST.upper()} \n",
            SAMPLE_DIGEST,
            id="bare-hex-digest-with-blank-line",
        ),
    ],
)
def test_parse_md5_sidecar_valid(content: str, expected: str) -> None:
    """Extract lowercase 32-character hex digests from BSD, GNU, and bare sidecars."""
    assert parse_md5_sidecar(content, "sample.xml.gz") == expected


@pytest.mark.parametrize(
    ("content", "match"),
    [
        pytest.param("", "Empty MD5 sidecar file for data.xml.gz", id="empty"),
        pytest.param("   \n\t\n  ", "Empty MD5 sidecar file for data.xml.gz", id="whitespace-only"),
        pytest.param("not-a-valid-md5", "Invalid MD5 sidecar content for data.xml.gz", id="malformed-text"),
        pytest.param("abc123", "Invalid MD5 sidecar content for data.xml.gz", id="short-hex"),
        pytest.param(
            f"SHA256(data.xml.gz)= {SAMPLE_DIGEST}",
            "Invalid MD5 sidecar content for data.xml.gz",
            id="wrong-algorithm-prefix",
        ),
    ],
)
@pytest.mark.parametrize("error_cls_str", ["custom", "preprocessor", None])
def test_parse_md5_sidecar_invalid_uses_error_cls(content: str, match: str, error_cls_str: str | None) -> None:
    """Raise the caller-supplied exception class for empty or malformed MD5 sidecar text."""

    class CustomSidecarError(RuntimeError):
        pass

    expected_error_type = ValueError
    err_args: dict[str, type[Exception]] = {}

    err_types: dict[str | None, type[Exception]] = {
        None: ValueError,
        "custom": CustomSidecarError,
        "preprocessor": FilePreprocessError,
    }

    expected_error_type = err_types[error_cls_str]
    if error_cls_str:
        err_args = {"error_cls": err_types[error_cls_str]}

    with pytest.raises(expected_error_type, match=match):
        parse_md5_sidecar(content, source_file="data.xml.gz", **err_args)


def test_parse_md5_checksums_file_parses_gnu_manifest() -> None:
    """Parse ``md5checksums.txt`` lines and strip leading ``./`` prefixes."""
    text = (
        "d41d8cd98f00b204e9800998ecf8427e  ./GCF_000001405_genomic.fna.gz\n"
        "098f6bcd4621d373cade4e832627b4f6  annotation_hashes.txt\n"
        "ignored malformed line\n"
    )
    assert parse_md5_checksums_file(text) == {
        PurePosixPath("GCF_000001405_genomic.fna.gz"): "d41d8cd98f00b204e9800998ecf8427e",
        PurePosixPath("annotation_hashes.txt"): "098f6bcd4621d373cade4e832627b4f6",
    }


STREAMED_PAYLOAD: Final[bytes] = b"streamed-payload"


@pytest.mark.parametrize(
    ("algorithm", "expected"),
    [
        pytest.param("sha256", hashlib.sha256(STREAMED_PAYLOAD).hexdigest(), id="sha256-hex"),
        pytest.param(
            "crc64nvme",
            base64.b64encode(_crc64nvme(STREAMED_PAYLOAD, 0).to_bytes(8, "big")).decode(),
            id="crc64nvme-base64",
        ),
    ],
)
def test_finalize_digest_formats_hex_and_crc64nvme_base64(algorithm: str, expected: str) -> None:
    """Return hex digests for hashlib hashers and base64 digests for Crc64NvmeHasher."""
    hasher = new_hasher(algorithm)
    hasher.update(STREAMED_PAYLOAD)
    assert finalize_digest(hasher) == expected


@pytest.mark.parametrize("algorithm", ["md5", "sha256", "blake2b"])
@pytest.mark.parametrize("algo_transform", TEXT_TRANSFORMATIONS)
@pytest.mark.parametrize(
    "digest_transform",
    [
        pytest.param(str.lower, id="lower-digest"),
        pytest.param(str.upper, id="upper-digest"),
    ],
)
@pytest.mark.parametrize("content", TEST_DATASETS)
def test_verify_stream_checksum_pass_hex_algorithms(
    algorithm: str,
    algo_transform: Callable[[str], str],
    digest_transform: Callable[[str], str],
    content: bytes,
) -> None:
    """Verify matching hex stream digests without case sensitivity and return lowercase hex."""
    expected = hashlib.new(algorithm, content).hexdigest()
    assert verify_stream_checksum(BytesIO(content), algo_transform(algorithm), digest_transform(expected)) == expected


@pytest.mark.parametrize("transformation", TEXT_TRANSFORMATIONS)
@pytest.mark.parametrize("content", TEST_DATASETS)
def test_verify_stream_checksum_pass_crc64nvme(
    transformation: Callable[[str], str],
    content: bytes,
) -> None:
    """Verify matching crc64nvme stream digests and return the base64 digest."""
    expected = base64.b64encode(_crc64nvme(content, 0).to_bytes(8, byteorder="big")).decode()
    assert verify_stream_checksum(BytesIO(content), transformation("crc64nvme"), expected) == expected


ACTUAL_BYTES_MD5: Final[str] = compute_stream_checksum(BytesIO(b"actual"), "md5")
ACTUAL_BYTES_SHA256: Final[str] = hashlib.sha256(b"actual").hexdigest()


@pytest.mark.parametrize(
    ("algorithm", "content", "wrong_expected", "source_file", "expected_msg"),
    [
        pytest.param(
            "md5",
            b"actual",
            "0" * 32,
            "sample.xml.gz",
            f"MD5 mismatch for sample.xml.gz: expected {'0' * 32}, got {ACTUAL_BYTES_MD5}",
            id="md5-with-source-file",
        ),
        pytest.param(
            "SHA256",
            b"actual",
            "F" * 64,
            "archive.tar",
            f"SHA256 mismatch for archive.tar: expected {'f' * 64}, got {ACTUAL_BYTES_SHA256}",
            id="sha256-uppercase-algo-and-digest",
        ),
        pytest.param(
            "md5",
            b"actual",
            "0" * 32,
            None,
            f"MD5 mismatch: expected {'0' * 32}, got {ACTUAL_BYTES_MD5}",
            id="none-source-file",
        ),
        pytest.param(
            "md5",
            b"actual",
            "0" * 32,
            "",
            f"MD5 mismatch: expected {'0' * 32}, got {ACTUAL_BYTES_MD5}",
            id="empty-source-file",
        ),
        pytest.param(
            "crc64nvme",
            b"",
            "aaaaaaaaaaa=",
            "empty.bin",
            "CRC64NVME mismatch for empty.bin: expected aaaaaaaaaaa=, got AAAAAAAAAAA=",
            id="crc64nvme-case-sensitive-base64",
        ),
    ],
)
@pytest.mark.parametrize(
    "error_cls_str",
    [
        pytest.param(None, id="default-valueerror"),
        pytest.param("preprocessor", id="preprocessor-error"),
        pytest.param("custom", id="custom-error"),
    ],
)
def test_verify_stream_checksum_fail_mismatch(
    algorithm: str,
    content: bytes,
    wrong_expected: str,
    source_file: str | None,
    expected_msg: str,
    error_cls_str: str | None,
) -> None:
    """Raise error_cls with algorithm and optional source file when the stream digest differs."""

    class CustomVerifyError(RuntimeError):
        pass

    err_types: dict[str | None, type[Exception]] = {
        None: ValueError,
        "custom": CustomVerifyError,
        "preprocessor": FilePreprocessError,
    }
    expected_error_type = err_types[error_cls_str]
    err_args: dict[str, type[Exception]] = {"error_cls": expected_error_type} if error_cls_str else {}

    with pytest.raises(expected_error_type) as exc_info:
        verify_stream_checksum(
            BytesIO(content),
            algorithm,
            wrong_expected,
            source_file=source_file,
            **err_args,
        )
    assert str(exc_info.value) == expected_msg


@pytest.mark.parametrize("transformation", TEXT_TRANSFORMATIONS)
@pytest.mark.parametrize("algorithm", UNSUPPORTED_ALGORITHMS)
def test_verify_stream_checksum_fail_unsupported_algorithm(
    algorithm: str,
    transformation: Callable[[str], str],
) -> None:
    """Raise ValueError when verify_stream_checksum is called with an unsupported algorithm."""
    with pytest.raises(ValueError, match="not supported"):
        verify_stream_checksum(BytesIO(b"data"), transformation(algorithm), "00")


def test_open_hashing_writer_and_verify_hasher_digest(tmp_path: Path) -> None:
    """open_hashing_writer hashes written chunks and verify_hasher_digest validates or rejects digests."""
    dest = tmp_path / "out.bin"
    payload = b"hello world"
    expected_sha256 = hashlib.sha256(payload).hexdigest()

    with open_hashing_writer(dest, "sha256", include_extras=False) as (write_chunk, hasher):
        assert hasher is not None
        write_chunk(b"hello ")
        write_chunk(b"world")

    assert dest.read_bytes() == payload
    assert hasher is not None
    assert verify_hasher_digest(hasher, "sha256", expected_sha256.upper(), source_file="out.bin") == expected_sha256

    with pytest.raises(FilePreprocessError, match=r"SHA256 mismatch for out\.bin"):
        verify_hasher_digest(hasher, "sha256", "0" * 64, source_file="out.bin", error_cls=FilePreprocessError)

    plain_dest = tmp_path / "plain.bin"
    with open_hashing_writer(plain_dest, None) as (write_plain, plain_hasher):
        assert plain_hasher is None
        write_plain(payload)
    assert plain_dest.read_bytes() == payload
