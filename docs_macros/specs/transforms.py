"""Discovery and page-context construction for table transform specifications."""

import functools
from pathlib import Path
from types import MappingProxyType

import pyarrow as pa

from docs_macros.constants import DOCS_DIR, TRANSFORM_SPECS_ROOT
from docs_macros.formatting import rel_posix, repo_blob_url, slugify_anchor
from docs_macros.specs.converters import build_rule_sections, resolve_rule_refs
from docs_macros.specs.models import (
    CaseLinkContext,
    TransformCaseContext,
    TransformRunContext,
    TransformSpecConfig,
    TransformSpecPageContext,
)
from docs_macros.specs.transform_examples import table_rows_block, table_schema_block
from docs_macros.tables.models import SimpleTableRow
from specs._loader.converter_spec import RuleCatalogue, load_rules
from specs._loader.transform_spec import TransformCase, TransformRun, load_transform_cases
from specs._loader.yaml_io import iter_spec_dirs, load_spec_attr, load_yaml_dict


def discover_transform_specs(
    specs_root: Path = TRANSFORM_SPECS_ROOT,
    docs_dir: Path = DOCS_DIR,
) -> MappingProxyType[str, TransformSpecConfig]:
    """Discover transform specification directories containing ``rules.yaml``.

    :param specs_root: Root containing transform specification families.
    :type specs_root: Path
    :param docs_dir: Documentation output directory.
    :type docs_dir: Path
    :return: Read-only mapping of specification names to configurations.
    :rtype: MappingProxyType[str, TransformSpecConfig]
    """
    configs: dict[str, TransformSpecConfig] = {}
    for data_dir in iter_spec_dirs(specs_root):
        raw_rules = load_yaml_dict(data_dir / "rules.yaml")
        module = str(raw_rules.get("transform_module", f"cdm_data_loaders.core.transforms.{data_dir.name}_transforms"))
        configs[data_dir.name] = TransformSpecConfig(
            name=data_dir.name,
            data_dir=data_dir,
            output=docs_dir / f"{data_dir.name}_transforms_specification.md",
            transform_module=module,
        )
    return MappingProxyType(configs)


@functools.cache
def _cached_default_transform_specs() -> MappingProxyType[str, TransformSpecConfig]:
    """Return cached repository transform specifications.

    :return: Repository transform specification mapping.
    :rtype: MappingProxyType[str, TransformSpecConfig]
    """
    return discover_transform_specs()


def resolve_transform_config(name_or_config: str | TransformSpecConfig) -> TransformSpecConfig:
    """Resolve a transform specification name or return a supplied configuration.

    :param name_or_config: Specification name or configuration.
    :type name_or_config: str | TransformSpecConfig
    :return: Resolved transform specification configuration.
    :rtype: TransformSpecConfig
    """
    if isinstance(name_or_config, TransformSpecConfig):
        return name_or_config
    configs = _cached_default_transform_specs()
    if name_or_config not in configs:
        msg = f"Unknown transform specification: {name_or_config!r}"
        raise KeyError(msg)
    return configs[name_or_config]


def _format_params(run: TransformRun) -> str:
    """Format transform arguments for a run table cell.

    :param run: Transform run.
    :type run: TransformRun
    :return: Comma-separated argument representations.
    :rtype: str
    """
    return ", ".join(f"`{key}={value!r}`" for key, value in run.params.items()) or "—"


def _build_run_context(
    case: TransformCase,
    run: TransformRun,
    inputs: dict[str, pa.Table],
    expected: dict[str, pa.Table],
) -> TransformRunContext:
    """Build a documentation run context with optional before-and-after fixtures.

    :param case: Case containing the run.
    :type case: TransformCase
    :param run: Executable transform run.
    :type run: TransformRun
    :param inputs: Named input tables.
    :type inputs: dict[str, pa.Table]
    :param expected: Named expected output tables.
    :type expected: dict[str, pa.Table]
    :return: Renderable run context.
    :rtype: TransformRunContext
    """
    outcome = f"`{run.output_type}`" if run.error is None else f"raises `{run.error.type}` (`{run.error.match}`)"
    context = TransformRunContext(
        id=run.id,
        input_type=run.input_type,
        output_type=run.output_type or "—",
        params_repr=_format_params(run),
        outcome=outcome,
        notes=run.notes,
        example=run.example,
        anchor=slugify_anchor("example", f"{case.name}-{run.id}") if run.example else "",
    )
    if not run.example:
        return context
    before = inputs[run.input]
    after = expected[run.expected or ""]
    return context.model_copy(
        update={
            "before_schema": table_schema_block(before, title="Before schema"),
            "before_rows": table_rows_block(before, title="Before rows"),
            "after_schema": table_schema_block(after, title="After schema"),
            "after_rows": table_rows_block(after, title="After rows"),
        },
    )


def _build_case_context(
    case: TransformCase,
    catalogue: RuleCatalogue,
    inputs: dict[str, pa.Table],
    expected: dict[str, pa.Table],
) -> TransformCaseContext:
    """Build a transform case context with resolved rule links.

    :param case: Transform case.
    :type case: TransformCase
    :param catalogue: Loaded rule catalogue.
    :type catalogue: RuleCatalogue
    :param inputs: Named input tables.
    :type inputs: dict[str, pa.Table]
    :param expected: Named expected output tables.
    :type expected: dict[str, pa.Table]
    :return: Renderable case context.
    :rtype: TransformCaseContext
    """
    return TransformCaseContext(
        name=case.name,
        title=case.title,
        anchor=case.anchor,
        transform=case.transform,
        rules=resolve_rule_refs(case.rules, catalogue),
        notes=case.notes,
        manifest_url=repo_blob_url(case.directory / "case.yaml"),
        runs=tuple(_build_run_context(case, run, inputs, expected) for run in case.runs),
    )


def _build_matrix(cases: tuple[TransformCase, ...]) -> tuple[tuple[str, ...], tuple[SimpleTableRow, ...]]:
    """Build a transform-by-input-type support matrix from manifest runs.

    :param cases: Loaded transform cases.
    :type cases: tuple[TransformCase, ...]
    :return: Matrix headers and rows.
    :rtype: tuple[tuple[str, ...], tuple[SimpleTableRow, ...]]
    """
    transform_names = tuple(dict.fromkeys(case.transform for case in cases if case.transform != "chained_parse_prefix"))
    input_types = tuple(dict.fromkeys(run.input_type for case in cases for run in case.runs))
    cells: dict[tuple[str, str], list[str]] = {}
    for case in cases:
        if case.transform == "chained_parse_prefix":
            continue
        for run in case.runs:
            marker = "✓" if run.error is None else "✗"
            anchor = slugify_anchor("example", f"{case.name}-{run.id}") if run.example else case.anchor
            cells.setdefault((run.input_type, case.transform), []).append(
                f"{marker} [`{run.id}`](#{anchor})",
            )
    rows = tuple(
        SimpleTableRow(
            cells=(
                f"`{input_type}`",
                *("<br>".join(cells.get((input_type, transform), ["—"])) for transform in transform_names),
            ),
        )
        for input_type in input_types
    )
    return ("Input type", *transform_names), rows


def build_transform_spec_context(name_or_config: str | TransformSpecConfig) -> TransformSpecPageContext:
    """Build the complete transform specification page context.

    :param name_or_config: Specification name or configuration.
    :type name_or_config: str | TransformSpecConfig
    :return: Transform page context.
    :rtype: TransformSpecPageContext
    """
    config = resolve_transform_config(name_or_config)
    catalogue = load_rules(config.data_dir / "rules.yaml")
    cases = load_transform_cases(config.data_dir)
    covering: dict[str, list[CaseLinkContext]] = {rule_id: [] for rule_id in catalogue.rules}
    for case in cases:
        for rule_id in case.rules:
            covering.setdefault(rule_id, []).append(
                CaseLinkContext(label=case.name, anchor=case.anchor, code_wrap=False),
            )
    sections = build_rule_sections(catalogue, covering, {}, empty_cases_fallback="")
    fixtures_path = config.data_dir / "shared" / "fixtures.py"
    inputs = load_spec_attr(fixtures_path, "INPUTS", dict)
    expected = load_spec_attr(fixtures_path, "EXPECTED", dict)
    case_contexts = tuple(_build_case_context(case, catalogue, inputs, expected) for case in cases)
    matrix_headers, matrix_rows = _build_matrix(cases)
    return TransformSpecPageContext(
        title=catalogue.title,
        intro=catalogue.intro,
        spec_dir_rel=rel_posix(config.data_dir),
        spec_dir_url=repo_blob_url(config.data_dir),
        transform_module=config.transform_module,
        transform_url=config.transform_module,
        sections=sections,
        cases=case_contexts,
        matrix_headers=matrix_headers,
        matrix_rows=matrix_rows,
    )
