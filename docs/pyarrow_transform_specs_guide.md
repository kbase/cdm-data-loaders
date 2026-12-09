# PyArrow Transform Specifications Developer Guide

This guide explains how to maintain the executable specifications under [`specs/transforms/pyarrow`](https://github.com/kbase/cdm-data-loaders/blob/develop/specs/transforms/pyarrow). The manifests drive both [`tests/cdm_data_loaders/core/transforms/test_pyarrow_transform_spec.py`](https://github.com/kbase/cdm-data-loaders/blob/develop/tests/cdm_data_loaders/core/transforms/test_pyarrow_transform_spec.py) and the generated [PyArrow Table Transform Specification](pyarrow_transforms_specification.md).

## Architecture

```text
specs/transforms/pyarrow/
├── rules.yaml
├── shared/
│   ├── fixtures.py
│   └── executor.py
└── spec/
    └── <nn>_<transform>/
        └── case.yaml
```

- `rules.yaml` defines stable rule IDs and testable behavior statements.
- `shared/fixtures.py` defines named input and expected `pyarrow.Table` objects, the public transform registry, and named schema arguments.
- `shared/executor.py` resolves manifest arguments and executes runs.
- Each `case.yaml` selects one transform, links rules, and declares passing and failing runs.
- `docs_macros/specs/transforms.py` builds rule sections, the input-type matrix, and case tables from the same manifests.

The generated `docs/pyarrow_transforms_specification.md` stub is ignored. `uv run python -m docs_macros` materializes it before a site build or development server.

## Adding or Changing Behavior

- Add or revise a rule in `rules.yaml`. Use one testable contract per rule.
- Add named input and expected tables in `shared/fixtures.py` when existing fixtures do not cover the behavior.
- Add a run to the appropriate `case.yaml`. Set `input_type` for every run and `output_type` for every passing run.
- Use `expected` for a passing run or `error` with an exception type and message regex for a rejection. A run must define exactly one outcome.
- Mark representative passing runs with `example: true`. Every case requires at least one example. Rejection runs cannot be examples.
- Reference the run's case from every rule it exercises. Tests reject unknown and uncovered rules.
- Register a new public transform in `TRANSFORMS` and add its case directory. Tests require every registered transform to have a case.
- Keep helper-only expected tables in `DERIVED_EXPECTED`. All other registry entries must have at least one manifest reference.

Example passing run:

```yaml
- id: string-view
  input: string_view
  input_type: string_view
  output_type: string_view
  params: {column_name: col, pattern: '^x', replacement: a}
  expected: regex_string_view
  example: true
```

Example rejection run:

```yaml
- id: reject-integer
  input: int8
  input_type: int8
  params: {column_name: col, pattern: x, replacement: a}
  error: {type: TypeError, match: Unsupported column data type}
```

Use `PARAM_VALUES` for Python objects such as `pyarrow.Schema` that YAML cannot represent. The executor resolves a string `schema` argument through this registry.

## Before-and-After Examples

The renderer reads `INPUTS` and `EXPECTED` for each example run. It does not execute transforms during documentation builds. Tests prove that each run produces its expected table.

Each example displays the input schema and rows followed by the output schema and rows. JSON serialization preserves nested values and renders dates, timestamps, decimals, and binary data as strings. Binary values use Base64. Matrix cells and run IDs link to example anchors.

Do not add documentation-only expected outputs. Update the shared expected fixture when behavior changes so tests and examples stay in sync.

## Coverage Model

Cover leaf types, containers, and physical layouts as separate dimensions:

- String variants, integer widths, booleans, temporal values, binary values, nulls, dictionaries, and unsupported types.
- Scalar columns, list variants, nested lists, structs, lists of structs, and map keys or values.
- Multiple chunks, zero chunks, empty inputs, sliced arrays, nulls, metadata, and nullability.
- In-place replacement, appended output, invalid paths, duplicate outputs, and transform-specific options.

Do not generate the Cartesian product of every dimension. Add a run when it establishes a distinct contract. The generated matrix marks passing runs with **✓**, expected rejections with **✗**, and unspecified combinations with a dash.

## Validation

Run the focused executable and documentation tests:

```sh
uv run pytest tests/cdm_data_loaders/core/transforms/test_pyarrow_transform_spec.py
uv run pytest -m docs
```

Then verify the generated site:

```sh
uv run python -m docs_macros
uv run --group docs zensical build --clean --strict
uv run python -m docs_macros --clean
```

When changing transform behavior, update the rules, expected fixtures, user guide, and function docstrings in the same task. Do not edit the generated specification stub to change page content.
