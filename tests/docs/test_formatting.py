"""Unit tests for ``docs_macros.formatting``."""

import gzip
from enum import Enum
from functools import partial
from pathlib import Path, PurePosixPath
from typing import Any, Final

import pyarrow as pa
import pytest
from pydantic import TypeAdapter
from pydantic_core import PydanticUndefined

from cdm_data_loaders.core.settings import CtsSettings
from docs_macros.constants import GITHUB_BLOB_BASE, REPO_ROOT, SRC_ROOT
from docs_macros.formatting import (
    JsonText,
    ModuleApiUrl,
    ModuleBlobUrl,
    NonNullStr,
    NormalizedProse,
    PyArrowPythonTypeLabel,
    PyArrowTypeExpr,
    _coerce_module_url,
    _coerce_pa_or_str,
    _is_api_page_url,
    _is_github_blob_url,
    _resolve_module_origin,
    _summarize_container_value,
    code_fence_for_text,
    coerce_json_text,
    coerce_non_null_str,
    coerce_normalized_prose,
    escape_table_cell,
    format_value_code,
    infer_code_lang,
    module_blob_url,
    pa_ctor_expr,
    pyarrow_to_python_type_label,
    read_code_block,
    rel_posix,
    repo_blob_url,
    slugify_anchor,
)

pytestmark = pytest.mark.docs

SAMPLE_JSON_BYTES: Final[bytes] = b'{"a": 1}\n'


class SampleEnum(Enum):
    """Sample enum for value formatting tests."""

    FIRST = "alpha"


class CallableWithoutName:
    """Callable object without ``__name__`` for tuple formatting tests."""

    def __call__(self) -> None:
        """Execute a no-op call."""

    def __repr__(self) -> str:
        """Return deterministic representation."""
        return "custom_callable"


def named_helper() -> None:
    """Named helper function for tuple formatting tests."""


def test_rel_posix_custom_start(tmp_path: Path) -> None:
    """Resolve relative POSIX paths against a custom base path."""
    target = tmp_path / "sub" / "a.txt"
    assert rel_posix(target, start=tmp_path) == "sub/a.txt"


def test_repo_blob_url_custom_repo_root(tmp_path: Path) -> None:
    """Resolve GitHub blob URLs against a custom repo_root path."""
    assert repo_blob_url(tmp_path / "pkg" / "x.py", repo_root=tmp_path) == f"{GITHUB_BLOB_BASE}/pkg/x.py"


def test_escape_table_cell_normalizes_crlf_and_pipes() -> None:
    """Replace CRLF, LF, and pipe characters in Markdown table cells."""
    assert escape_table_cell("a\r\nb\nc|d") == r"a b c\|d"


@pytest.mark.parametrize(
    ("text", "min_backticks", "expected"),
    [
        pytest.param("plain", None, "````", id="default-min-backticks"),
        pytest.param("plain", 1, "`", id="min-one-with-no-backticks"),
    ],
)
def test_code_fence_for_text_minimum_bounds(text: str, min_backticks: int | None, expected: str) -> None:
    """Return a fence honoring default and minimum-width backtick counts."""
    actual = (
        code_fence_for_text(text) if min_backticks is None else code_fence_for_text(text, min_backticks=min_backticks)
    )
    assert actual == expected


@pytest.mark.parametrize(
    ("prefix", "value", "expected"),
    [
        pytest.param("p", "/a/b/", "p-a-b", id="strip-leading-and-trailing-hyphens"),
        pytest.param("", "a/b", "a-b", id="empty-prefix"),
        pytest.param("p", "---", "p", id="empty-cleaned-value-returns-prefix"),
    ],
)
def test_slugify_anchor_edge_cases(prefix: str, value: str, expected: str) -> None:
    """Normalize anchors across empty prefixes and punctuation-bound inputs."""
    assert slugify_anchor(prefix, value) == expected


def test_resolve_module_origin_uses_first_colon_segment() -> None:
    """Split on the first colon when extra colons follow the symbol name."""
    resolved = _resolve_module_origin("cdm_data_loaders.core.settings:CtsSettings:extra")
    assert resolved == (SRC_ROOT / "core" / "settings.py").resolve()


def test_module_blob_url_uses_explicit_repo_root() -> None:
    """Compute GitHub blob URLs relative to a custom repo_root argument."""
    custom_root = REPO_ROOT.parent
    expected = f"{GITHUB_BLOB_BASE}/{REPO_ROOT.name}/src/cdm_data_loaders/core/settings.py"
    assert module_blob_url("cdm_data_loaders.core.settings", repo_root=custom_root) == expected


@pytest.mark.parametrize(
    ("value", "expected"),
    [
        pytest.param(pa.schema([pa.field("x", pa.int64())]), "`pa.Schema` (1 fields)", id="pyarrow-schema"),
        pytest.param((named_helper, CallableWithoutName()), "`(named_helper, custom_callable,)`", id="callable-tuple"),
        pytest.param({"b": 1, "a": 2}, "mapping with keys `['a', 'b']`", id="sorted-mapping-keys"),
        pytest.param(42, None, id="scalar-returns-none"),
    ],
)
def test_summarize_container_value_cases(value: object, expected: str | None) -> None:
    """Summarize schemas, callable tuples, and mappings while returning None for scalars."""
    assert _summarize_container_value(value) == expected


@pytest.mark.parametrize(
    ("raw_value", "extra_kwargs", "use_repo_file", "use_tmp_repo_root", "expected"),
    [
        pytest.param(PydanticUndefined, {}, False, False, "*(required)*", id="undefined-default-label"),
        pytest.param(
            PydanticUndefined,
            {"undefined_label": "REQUIRED"},
            False,
            False,
            "REQUIRED",
            id="undefined-custom-label",
        ),
        pytest.param(SampleEnum.FIRST, {}, False, False, "`'alpha'`", id="enum-member"),
        pytest.param(None, {}, True, True, "`dir/f.txt`", id="repo-relative-path"),
        pytest.param(PurePosixPath("a/b"), {}, False, True, "`a/b`", id="pure-posix-path"),
        pytest.param({"a": 1}, {"summarize_containers": False}, False, False, "`{'a': 1}`", id="mapping-unsummarized"),
        pytest.param(
            {"b": 1, "a": 2},
            {"summarize_containers": True},
            False,
            False,
            "mapping with keys `['a', 'b']`",
            id="mapping-summarized",
        ),
    ],
)
def test_format_value_code_cases(
    tmp_path: Path,
    raw_value: object,
    extra_kwargs: dict[str, Any],
    *,
    use_repo_file: bool,
    use_tmp_repo_root: bool,
    expected: str,
) -> None:
    """Format undefined defaults, enums, paths, and containers."""
    value = tmp_path / "dir" / "f.txt" if use_repo_file else raw_value
    kwargs = dict(extra_kwargs)
    if use_tmp_repo_root:
        kwargs["repo_root"] = tmp_path
    assert format_value_code(value, **kwargs) == expected


@pytest.mark.parametrize(
    ("filename", "default_lang", "expected"),
    [
        pytest.param("notes.unknown", None, "text", id="unknown-uses-default-text"),
        pytest.param("checksum.md5", "json", "text", id="md5-forces-text"),
        pytest.param("notes.txt", "json", "text", id="txt-forces-text"),
        pytest.param("data.json", "yaml", "yaml", id="custom-default-overrides-suffix"),
        pytest.param("data.json.gz", "text", "json", id="gzip-json-resolves-inner-suffix"),
        pytest.param("config.yaml", "text", "yaml", id="yaml-suffix"),
        pytest.param("gz.data", "text", "text", id="gz-without-suffix-falls-back"),
    ],
)
def test_infer_code_lang_cases(filename: str, default_lang: str | None, expected: str) -> None:
    """Resolve fenced code languages across overrides, .txt/.md5, and .gz suffixes."""
    path = Path(filename)
    actual = infer_code_lang(path) if default_lang is None else infer_code_lang(path, default_lang=default_lang)
    assert actual == expected


@pytest.mark.parametrize(
    (
        "filename",
        "raw_bytes",
        "call_kwargs",
        "expected_content",
        "expected_lang",
        "expected_fence",
        "expected_title",
        "expected_linenums",
    ),
    [
        pytest.param(
            "plain.json",
            SAMPLE_JSON_BYTES,
            {},
            '{"a": 1}',
            "json",
            "```",
            "",
            False,
            id="plain-json-defaults",
        ),
        pytest.param(
            "item.json.gz",
            gzip.compress(SAMPLE_JSON_BYTES),
            {"min_backticks": 5, "title": "Header", "linenums": True},
            '{"a": 1}',
            "json",
            "`````",
            "Header",
            True,
            id="gzip-json-custom-fence-and-title",
        ),
        pytest.param(
            "blob.bin",
            b"abc  \n",
            {"lang": None},
            "abc",
            "text",
            "```",
            "",
            False,
            id="unknown-binary-null-lang",
        ),
        pytest.param(
            "plain.json",
            SAMPLE_JSON_BYTES,
            {"lang": "yaml"},
            '{"a": 1}',
            "yaml",
            "```",
            "",
            False,
            id="yaml-lang-override",
        ),
    ],
)
def test_read_code_block_cases(
    tmp_path: Path,
    filename: str,
    raw_bytes: bytes,
    call_kwargs: dict[str, Any],
    expected_content: str,
    expected_lang: str,
    expected_fence: str,
    expected_title: str,
    *,
    expected_linenums: bool,
) -> None:
    """Read plain, gzipped, and unrecognized files with default and explicit options."""
    target = tmp_path / filename
    target.write_bytes(raw_bytes)
    block = read_code_block(target, **call_kwargs)
    assert block.content == expected_content
    assert block.lang == expected_lang
    assert block.fence == expected_fence
    assert block.title == expected_title
    assert block.linenums is expected_linenums


def test_pa_ctor_expr_duration_fallback() -> None:
    """Fall back to str(dtype) when pa_ctor_expr receives an unsupported PyArrow type."""
    duration = pa.duration("s")
    assert pa_ctor_expr(duration) == str(duration)


def test_pyarrow_to_python_type_label_dictionary_unwrap() -> None:
    """Unwrap dictionary value types when formatting Python type labels."""
    assert pyarrow_to_python_type_label(pa.dictionary(pa.int32(), pa.string())) == "`str`"


@pytest.mark.parametrize(
    ("raw", "expected"),
    [
        pytest.param(pa.string(), "pa.string()", id="arrow-type"),
        pytest.param("custom", "custom", id="passthrough-string"),
    ],
)
def test_coerce_pa_or_str_pass(raw: object, expected: str) -> None:
    """Format pa.DataType inputs and pass existing strings through unchanged."""
    assert _coerce_pa_or_str(raw, pa_ctor_expr) == expected


@pytest.mark.parametrize(
    ("annotation", "expected"),
    [
        pytest.param(PyArrowTypeExpr, "pa.int64()", id="type-expr"),
        pytest.param(PyArrowPythonTypeLabel, "`int`", id="python-type-label"),
    ],
)
def test_pyarrow_annotated_type_adapters_pass(annotation: object, expected: str) -> None:
    """Validate PyArrowTypeExpr and PyArrowPythonTypeLabel annotated validators."""
    assert TypeAdapter(annotation).validate_python(pa.int64()) == expected


def test_coerce_pa_or_str_fail_invalid_type() -> None:
    """Reject non-DataType non-str values with TypeError."""
    with pytest.raises(TypeError, match=r"Expected pa\.DataType or str, got int"):
        _coerce_pa_or_str(123, pa_ctor_expr)


@pytest.mark.parametrize("use_adapter", [False, True], ids=["direct", "type-adapter"])
@pytest.mark.parametrize(
    ("raw", "expected"),
    [
        pytest.param('{"k": 1}', '{"k": 1}', id="str-passthrough"),
        pytest.param({"k": 1}, '{"k": 1}', id="mapping-serialized"),
        pytest.param([1, 2], "[1, 2]", id="list-serialized"),
        pytest.param((1, 2), "[1, 2]", id="tuple-serialized"),
    ],
)
def test_coerce_json_text_pass(*, use_adapter: bool, raw: object, expected: str) -> None:
    """Coerce strings, mappings, lists, and tuples to JSON text."""
    actual = TypeAdapter(JsonText).validate_python(raw) if use_adapter else coerce_json_text(raw)
    assert actual == expected


def test_coerce_json_text_fail_invalid_type() -> None:
    """Reject non-JSON-text source types with an informative TypeError."""
    with pytest.raises(TypeError, match="Expected str, Mapping, or sequence, got int"):
        coerce_json_text(123)


@pytest.mark.parametrize("use_adapter", [False, True], ids=["direct", "type-adapter"])
@pytest.mark.parametrize(
    ("raw", "expected"),
    [
        pytest.param(None, "", id="none-becomes-empty"),
        pytest.param("  hello\n\tworld  ", "hello world", id="whitespace-collapsed"),
    ],
)
def test_coerce_normalized_prose_pass(*, use_adapter: bool, raw: object, expected: str) -> None:
    """Normalize None and multi-line whitespace prose strings."""
    actual = TypeAdapter(NormalizedProse).validate_python(raw) if use_adapter else coerce_normalized_prose(raw)
    assert actual == expected


def test_coerce_normalized_prose_fail_invalid_type() -> None:
    """Reject non-string prose values with an informative TypeError."""
    with pytest.raises(TypeError, match="Expected str or None, got int"):
        coerce_normalized_prose(123)


@pytest.mark.parametrize("use_adapter", [False, True], ids=["direct", "type-adapter"])
@pytest.mark.parametrize(
    ("raw", "expected"),
    [
        pytest.param(None, "", id="none-becomes-empty"),
        pytest.param("  keep spaces  ", "  keep spaces  ", id="string-preserved"),
    ],
)
def test_coerce_non_null_str_pass(*, use_adapter: bool, raw: object, expected: str) -> None:
    """Coerce None to empty string while keeping string inputs intact."""
    actual = TypeAdapter(NonNullStr).validate_python(raw) if use_adapter else coerce_non_null_str(raw)
    assert actual == expected


def test_coerce_non_null_str_fail_invalid_type() -> None:
    """Reject non-string values in coerce_non_null_str."""
    with pytest.raises(TypeError, match="Expected str or None, got int"):
        coerce_non_null_str(123)


@pytest.mark.parametrize(
    ("candidate", "expected"),
    [
        pytest.param("api/mod.md", True, id="valid-api-md"),
        pytest.param("api/mod.txt", False, id="wrong-suffix"),
        pytest.param("other/mod.md", False, id="wrong-prefix"),
        pytest.param("API/mod.md", False, id="uppercase-prefix"),
        pytest.param("api/mod.MD", False, id="uppercase-suffix"),
    ],
)
def test_is_api_page_url_cases(candidate: str, *, expected: bool) -> None:
    """Match lowercase api/*.md documentation paths."""
    assert _is_api_page_url(candidate) is expected


@pytest.mark.parametrize(
    ("candidate", "expected"),
    [
        pytest.param(f"{GITHUB_BLOB_BASE}/src/x.py", True, id="matching-github-blob"),
        pytest.param("https://example.com/src/x.py", False, id="external-url"),
    ],
)
def test_is_github_blob_url_cases(candidate: str, *, expected: bool) -> None:
    """Match strings starting with GITHUB_BLOB_BASE."""
    assert _is_github_blob_url(candidate) is expected


@pytest.mark.parametrize(
    ("raw", "expected_suffix"),
    [
        pytest.param(None, None, id="none"),
        pytest.param(CtsSettings, "cdm_data_loaders.core.settings", id="type-object"),
        pytest.param("api/a.md", "api/a.md", id="passthrough-url"),
        pytest.param("pkg.mod", "pkg.mod", id="module-string"),
    ],
)
def test_coerce_module_url_pass(tmp_path: Path, raw: object, expected_suffix: str | None) -> None:
    """Coerce None, classes, passthrough URLs, and module strings via _coerce_module_url."""

    def custom_resolver(module_name: str, root: Path) -> str:
        """Return deterministic URL combining module and root."""
        return f"{root.name}:{module_name}"

    expected = (
        None
        if expected_suffix is None
        else (expected_suffix if expected_suffix == "api/a.md" else f"{tmp_path.name}:{expected_suffix}")
    )
    assert _coerce_module_url(raw, tmp_path, passthrough_check=_is_api_page_url, resolver=custom_resolver) == expected


@pytest.mark.parametrize(
    ("annotation", "raw", "context_key", "expected"),
    [
        pytest.param(ModuleApiUrl, None, None, None, id="api-none"),
        pytest.param(ModuleApiUrl, "api/existing.md", None, "api/existing.md", id="api-passthrough"),
        pytest.param(
            ModuleApiUrl,
            CtsSettings,
            None,
            "api/cdm_data_loaders/core/settings.md",
            id="api-class-no-context",
        ),
        pytest.param(
            ModuleApiUrl,
            CtsSettings,
            "empty",
            "api/cdm_data_loaders/core/settings.md",
            id="api-class-empty-context",
        ),
        pytest.param(
            ModuleApiUrl,
            CtsSettings,
            "src_root",
            None,
            id="api-class-outside-custom-root",
        ),
        pytest.param(ModuleBlobUrl, None, None, None, id="blob-none"),
        pytest.param(
            ModuleBlobUrl,
            f"{GITHUB_BLOB_BASE}/README.md",
            None,
            f"{GITHUB_BLOB_BASE}/README.md",
            id="blob-passthrough",
        ),
        pytest.param(
            ModuleBlobUrl,
            CtsSettings,
            None,
            f"{GITHUB_BLOB_BASE}/src/cdm_data_loaders/core/settings.py",
            id="blob-class-no-context",
        ),
        pytest.param(
            ModuleBlobUrl,
            CtsSettings,
            "empty",
            f"{GITHUB_BLOB_BASE}/src/cdm_data_loaders/core/settings.py",
            id="blob-class-empty-context",
        ),
        pytest.param(
            ModuleBlobUrl,
            CtsSettings,
            "repo_root",
            None,
            id="blob-class-outside-custom-root",
        ),
    ],
)
def test_module_url_type_adapters_pass(
    tmp_path: Path,
    annotation: object,
    raw: object,
    context_key: str | None,
    expected: str | None,
) -> None:
    """Validate ModuleApiUrl and ModuleBlobUrl annotated adapters with and without context."""
    custom_src = tmp_path / "src"
    custom_src.mkdir()
    context: dict[str, Any] | None = None
    if context_key == "empty":
        context = {}
    elif context_key is not None:
        context = {context_key: custom_src}

    actual = (
        TypeAdapter(annotation).validate_python(raw)
        if context is None
        else TypeAdapter(annotation).validate_python(raw, context=context)
    )
    assert actual == expected


@pytest.mark.parametrize(
    "mode",
    [
        pytest.param("helper", id="helper"),
        pytest.param("api-adapter", id="module-api-url"),
        pytest.param("blob-adapter", id="module-blob-url"),
    ],
)
def test_module_url_coercers_fail_invalid_type(tmp_path: Path, mode: str) -> None:
    """Reject unsupported input types in _coerce_module_url, ModuleApiUrl, and ModuleBlobUrl."""

    def custom_resolver(module_name: str, root: Path) -> str:
        """Return deterministic URL combining module and root."""
        return f"{root.name}:{module_name}"

    if mode == "helper":
        call = partial(_coerce_module_url, 123, tmp_path, passthrough_check=_is_api_page_url, resolver=custom_resolver)
    elif mode == "api-adapter":
        call = partial(TypeAdapter(ModuleApiUrl).validate_python, 123)
    else:
        call = partial(TypeAdapter(ModuleBlobUrl).validate_python, 123)

    with pytest.raises(TypeError, match="Expected str, type, or None, got int"):
        call()
