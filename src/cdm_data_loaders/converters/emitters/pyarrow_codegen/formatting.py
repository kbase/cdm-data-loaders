"""PyArrow expression formatters for Python schema codegen."""

import shutil
import subprocess
import tempfile
from collections.abc import Mapping, Sequence
from pathlib import Path
from typing import Final

import pyarrow as pa
from frozendict import frozendict

from cdm_data_loaders.converters.emitters.pyarrow_codegen.expressions import (
    CallExpr,
    ComponentExpr,
    DictExpr,
    ListExpr,
    RawExpr,
    TypeExpr,
)
from cdm_data_loaders.converters.emitters.pyarrow_codegen.naming import (
    ComponentKey,
    RenderedFieldSpec,
    to_upper_snake,
)
from cdm_data_loaders.utils.arrow_schema import decode_field_metadata

PA_SCALAR_EXPR: Final[Mapping[pa.DataType, str]] = frozendict(
    {
        pa.null(): "pa.null()",
        pa.string(): "pa.string()",
        pa.large_string(): "pa.large_string()",
        pa.string_view(): "pa.string_view()",
        pa.bool_(): "pa.bool_()",
        pa.int8(): "pa.int8()",
        pa.int16(): "pa.int16()",
        pa.int32(): "pa.int32()",
        pa.int64(): "pa.int64()",
        pa.uint8(): "pa.uint8()",
        pa.uint16(): "pa.uint16()",
        pa.uint32(): "pa.uint32()",
        pa.uint64(): "pa.uint64()",
        pa.float16(): "pa.float16()",
        pa.float32(): "pa.float32()",
        pa.float64(): "pa.float64()",
        pa.date32(): "pa.date32()",
        pa.date64(): "pa.date64()",
        pa.binary(): "pa.binary()",
        pa.large_binary(): "pa.large_binary()",
        pa.binary_view(): "pa.binary_view()",
    }
)


def _render_parametric_scalar_expr(dtype: pa.DataType) -> str:
    """Render a parametric PyArrow scalar ``DataType`` as a Python constructor expression.

    :param pa.DataType dtype: Parametric PyArrow scalar data type.
    :return str: Python constructor expression string.
    :raises KeyError: If ``dtype`` is not a supported parametric scalar type.
    """
    if isinstance(dtype, pa.Decimal128Type | pa.Decimal256Type):
        fn = "decimal128" if isinstance(dtype, pa.Decimal128Type) else "decimal256"
        return f"pa.{fn}({dtype.precision}, {dtype.scale})"
    if isinstance(dtype, pa.TimestampType):
        return (
            f"pa.timestamp({dtype.unit!r}, tz={dtype.tz!r})"
            if dtype.tz is not None
            else f"pa.timestamp({dtype.unit!r})"
        )
    if isinstance(dtype, pa.Time64Type | pa.Time32Type):
        fn = "time64" if isinstance(dtype, pa.Time64Type) else "time32"
        return f"pa.{fn}({dtype.unit!r})"
    if isinstance(dtype, pa.FixedSizeBinaryType):
        return f"pa.binary({dtype.byte_width})"
    if isinstance(dtype, pa.DictionaryType):
        idx_expr = render_scalar_type_expr(dtype.index_type)
        val_expr = render_scalar_type_expr(dtype.value_type)
        if dtype.ordered:
            return f"pa.dictionary({idx_expr}, {val_expr}, ordered=True)"
        return f"pa.dictionary({idx_expr}, {val_expr})"
    raise KeyError(dtype)


def render_scalar_type_expr(dtype: pa.DataType) -> str:
    """Render a scalar PyArrow ``DataType`` as a Python constructor expression.

    :param pa.DataType dtype: Scalar PyArrow data type.
    :return str: Python constructor expression string.
    :raises KeyError: If ``dtype`` is not a supported scalar type.
    """
    if dtype in PA_SCALAR_EXPR:
        return PA_SCALAR_EXPR[dtype]
    return _render_parametric_scalar_expr(dtype)


def field_spec_from_pa(pa_field: pa.Field, type_expr: TypeExpr) -> RenderedFieldSpec:
    """Build a ``RenderedFieldSpec`` from a ``pa.Field`` and its structured type expression.

    :param pa.Field pa_field: Source PyArrow field.
    :param TypeExpr type_expr: Structured Python constructor expression for ``pa_field.type``.
    :return RenderedFieldSpec: Rendered field specification.
    """
    metadata = dict(sorted(decode_field_metadata(pa_field.metadata).items())) if pa_field.metadata else None
    return RenderedFieldSpec(
        name=pa_field.name,
        type_expr=type_expr,
        nullable=pa_field.nullable,
        metadata=metadata,
    )


def build_type_expr(dtype: pa.DataType) -> TypeExpr:
    """Build a structured Python constructor expression for any PyArrow ``DataType``.

    :param pa.DataType dtype: PyArrow data type.
    :return TypeExpr: Structured Python constructor expression.
    """
    if isinstance(dtype, pa.ListType):
        item_field = dtype.value_field
        item_expr = build_field_call(field_spec_from_pa(item_field, build_type_expr(item_field.type)))
        return CallExpr("pa.list_", (item_expr,))
    if isinstance(dtype, pa.MapType):
        key_expr = build_type_expr(dtype.key_field.type)
        val_field = dtype.item_field
        val_expr = build_field_call(field_spec_from_pa(val_field, build_type_expr(val_field.type)))
        return CallExpr("pa.map_", (key_expr, val_expr))
    if isinstance(dtype, pa.StructType):
        struct_fields = tuple(field_spec_from_pa(f, build_type_expr(f.type)) for f in dtype)
        return build_struct_expr(struct_fields)
    return RawExpr(render_scalar_type_expr(dtype))


def render_expr(expr: TypeExpr, component_names: Mapping[ComponentKey, str] | None = None) -> str:
    """Render a structured expression, resolving component references when names are supplied.

    :param TypeExpr expr: Structured Python expression.
    :param Mapping[ComponentKey, str] | None component_names: Assigned component constant names.
    :return str: Python expression string.
    :raises ValueError: If a component reference is rendered without its assigned name.
    """
    if isinstance(expr, RawExpr):
        return expr.source
    if isinstance(expr, ComponentExpr):
        if component_names is None or expr.key not in component_names:
            msg = f"Component name is unavailable for {expr.key}"
            raise ValueError(msg)
        return component_names[expr.key]
    if isinstance(expr, ListExpr):
        return f"[{', '.join(render_expr(item, component_names) for item in expr.items)}]"
    if isinstance(expr, DictExpr):
        items = ", ".join(f"{key!r}: {render_expr(value, component_names)}" for key, value in expr.items)
        return f"{{{items}}}"
    args = [render_expr(arg, component_names) for arg in expr.args]
    args.extend(f"{name}={render_expr(value, component_names)}" for name, value in expr.kwargs)
    return f"{expr.function}({', '.join(args)})"


def build_field_call(spec: RenderedFieldSpec) -> CallExpr:
    """Build a structured ``pa.field(...)`` expression from ``spec``.

    :param RenderedFieldSpec spec: Field rendering specification.
    :return CallExpr: Structured ``pa.field(...)`` call.
    """
    kwargs = [("nullable", RawExpr(repr(spec.nullable)))]
    if spec.metadata:
        metadata = DictExpr(tuple((key, RawExpr(repr(value))) for key, value in sorted(spec.metadata.items())))
        kwargs.append(("metadata", metadata))
    return CallExpr("pa.field", (RawExpr(repr(spec.name)), spec.type_expr), tuple(kwargs))


def build_struct_expr(fields: Sequence[RenderedFieldSpec]) -> CallExpr:
    """Build a structured ``pa.struct([...])`` expression from ``fields``.

    :param Sequence[RenderedFieldSpec] fields: Sequence of field rendering specifications.
    :return CallExpr: Structured ``pa.struct([...])`` call.
    """
    return CallExpr("pa.struct", (ListExpr(tuple(build_field_call(field) for field in fields)),))


def format_struct_assignment(
    const_name: str,
    fields: Sequence[RenderedFieldSpec],
    component_names: Mapping[ComponentKey, str] | None = None,
) -> str:
    """Format a top-level ``<NAME>_STRUCT: Final[pa.StructType] = pa.struct([...])`` assignment.

    :param str const_name: Constant identifier for the struct component.
    :param Sequence[RenderedFieldSpec] fields: Sequence of field rendering specifications.
    :param Mapping[ComponentKey, str] | None component_names: Assigned component constant names.
    :return str: Unwrapped Python assignment statement for Ruff to format.
    """
    struct_expr = render_expr(build_struct_expr(fields), component_names)
    return f"{const_name}: Final[pa.StructType] = {struct_expr}"


def format_schema_exports(
    table_roots: Mapping[str, ComponentKey | RenderedFieldSpec],
    component_names: Mapping[ComponentKey, str],
    *,
    table_constants: bool = False,
    *,
    table_constants: bool = False,
) -> list[str]:
    """Format the ``SCHEMA``, ``*_SCHEMA``, and ``SCHEMAS`` export statements for a schema module.

    :param table_roots: Mapping from table tag name to its root component key or scalar field spec.
    :type table_roots: Mapping[str, ComponentKey | RenderedFieldSpec]
    :param component_names: Mapping from ``ComponentKey`` to assigned constant name.
    :type component_names: Mapping[ComponentKey, str]
    :param table_constants: Whether to emit ``*_TABLE`` constants for ``SCHEMAS`` keys.
    :type table_constants: bool
    :return: Lines defining top-level ``pa.Schema`` constants and ``SCHEMAS``.
    :rtype: list[str]
    """
    lines: list[str] = []
    has_entry_table = "entry" in table_roots
    schema_var_by_tag: dict[str, str] = {}
    for tag_name, root_target in table_roots.items():
        schema_var = "SCHEMA" if has_entry_table and tag_name == "entry" else f"{to_upper_snake(tag_name)}_SCHEMA"
        schema_var_by_tag[tag_name] = schema_var

        if isinstance(root_target, tuple):
            comp_const = component_names[root_target]
            lines.append(f"{schema_var}: Final[pa.Schema] = assemble_pyarrow_schema({comp_const})")
        else:
            field_expr = render_expr(build_field_call(root_target), component_names)
            lines.append(f"{schema_var}: Final[pa.Schema] = assemble_pyarrow_schema([{field_expr}])")

    if not has_entry_table and len(table_roots) == 1:
        only_var = next(iter(schema_var_by_tag.values()))
        lines.append(f"SCHEMA: Final[pa.Schema] = {only_var}")

    table_keys = {tag: f"{to_upper_snake(tag)}_TABLE" if table_constants else fmt_str(tag) for tag in table_roots}
    entries_str = ", ".join(f"{table_keys[tag]}: {var}" for tag, var in schema_var_by_tag.items())
    schemas_single = f"SCHEMAS: Final[dict[str, pa.Schema]] = {{{entries_str}}}"
    if len(schemas_single) <= MAX_LINE_LENGTH:
        lines.append(schemas_single)
    else:
        items_block = "\n".join(f"    {table_keys[tag]}: {var}," for tag, var in schema_var_by_tag.items())
        lines.append(f"SCHEMAS: Final[dict[str, pa.Schema]] = {{\n{items_block}\n}}")
    lines.append("")
    return lines


def format_python_source(source: str) -> str:
    """Format generated Python source and apply safe Ruff lint fixes.

    :param str source: Generated Python module source.
    :return str: Ruff-formatted and lint-fixed Python source.
    :raises RuntimeError: If the Ruff executable is unavailable.
    :raises subprocess.CalledProcessError: If Ruff rejects the generated source.
    """
    ruff = shutil.which("ruff")
    if ruff is None:
        msg = "Ruff is required to format generated Python schema modules"
        raise RuntimeError(msg)
    formatted = subprocess.run(  # noqa: S603
        [ruff, "format", "--stdin-filename", "schema.py", "-"],
        input=source,
        text=True,
        capture_output=True,
        check=True,
    ).stdout
    checked = subprocess.run(  # noqa: S603
        [ruff, "check", "--fix", "--stdin-filename", "schema.py", "-"],
        input=formatted,
        text=True,
        capture_output=True,
        check=False,
    )
    if checked.returncode not in {0, 1} or not checked.stdout:
        raise subprocess.CalledProcessError(
            checked.returncode,
            checked.args,
            output=checked.stdout,
            stderr=checked.stderr,
        )
    return checked.stdout


def format_python_sources(sources: Mapping[Path, str]) -> dict[Path, str]:
    """Format and lint-fix a set of Python modules with one Ruff invocation per command.

    :param Mapping[Path, str] sources: Destination paths and their unformatted Python source.
    :return dict[Path, str]: Destination paths mapped to formatted and lint-fixed source.
    :raises RuntimeError: If the Ruff executable is unavailable.
    :raises subprocess.CalledProcessError: If Ruff rejects a generated source file.
    """
    if not sources:
        return {}
    ruff = shutil.which("ruff")
    if ruff is None:
        msg = "Ruff is required to format generated Python schema modules"
        raise RuntimeError(msg)
    with tempfile.TemporaryDirectory(prefix="pyarrow-schema-codegen-") as temp_dir:
        temp_paths: dict[Path, Path] = {}
        for index, (output, source) in enumerate(sources.items()):
            temp_path = Path(temp_dir) / f"schema_{index}.py"
            temp_path.write_text(source, encoding="utf-8")
            temp_paths[output] = temp_path
        subprocess.run(  # noqa: S603
            [ruff, "format", temp_dir],
            text=True,
            capture_output=True,
            check=True,
        )
        subprocess.run(  # noqa: S603
            [ruff, "check", "--fix", "--exit-zero", temp_dir],
            text=True,
            capture_output=True,
            check=True,
        )
        return {output: temp_path.read_text(encoding="utf-8") for output, temp_path in temp_paths.items()}
