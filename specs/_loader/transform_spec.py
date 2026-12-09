"""Load executable PyArrow transform specifications and their case manifests."""

from pathlib import Path
from typing import Any

from pydantic import BaseModel, ConfigDict, Field, model_validator

from specs._loader.yaml_io import CASE_MANIFEST, format_case_anchor, load_yaml_dict


class TransformError(BaseModel):
    """Expected exception raised by a transform run."""

    model_config = ConfigDict(extra="forbid", frozen=True)

    type: str
    match: str


class TransformRun(BaseModel):
    """One transform invocation over a named input fixture."""

    model_config = ConfigDict(extra="forbid", frozen=True)

    id: str
    input: str
    params: dict[str, Any] = Field(default_factory=dict)
    expected: str | None = None
    error: TransformError | None = None
    input_type: str
    output_type: str | None = None
    notes: str = ""
    example: bool = False

    @model_validator(mode="after")
    def _validate_outcome(self) -> "TransformRun":
        """Require exactly one expected output or error.

        :return: Validated transform run.
        :rtype: TransformRun
        """
        if (self.expected is None) == (self.error is None):
            msg = "A transform run must define exactly one of expected or error"
            raise ValueError(msg)
        if self.expected is not None and self.output_type is None:
            msg = "A passing transform run must define output_type"
            raise ValueError(msg)
        if self.example and self.error is not None:
            msg = "A transform run example must be a passing run"
            raise ValueError(msg)
        return self


class TransformCase(BaseModel):
    """A transform case manifest and its ordered runs."""

    model_config = ConfigDict(extra="forbid", frozen=True)

    name: str
    directory: Path
    title: str
    transform: str
    rules: tuple[str, ...]
    notes: str
    runs: tuple[TransformRun, ...]

    @property
    def anchor(self) -> str:
        """Return the stable HTML anchor for the case.

        :return: Lowercase case anchor.
        :rtype: str
        """
        return format_case_anchor("spec", self.name)


def load_transform_case(manifest: Path) -> TransformCase:
    """Load one transform ``case.yaml`` manifest.

    :param manifest: Path to a transform case manifest.
    :type manifest: Path
    :return: Parsed transform case.
    :rtype: TransformCase
    """
    raw = load_yaml_dict(manifest)
    return TransformCase(
        name=manifest.parent.name,
        directory=manifest.parent.resolve(),
        title=raw["title"],
        transform=raw["transform"],
        rules=tuple(raw.get("rules", ())),
        notes=raw.get("notes", "").strip(),
        runs=tuple(TransformRun.model_validate(run) for run in raw["runs"]),
    )


def load_transform_cases(spec_dir: Path) -> tuple[TransformCase, ...]:
    """Load all transform cases below a specification directory.

    :param spec_dir: Transform specification root containing ``spec/``.
    :type spec_dir: Path
    :return: Cases sorted by directory name.
    :rtype: tuple[TransformCase, ...]
    """
    return tuple(load_transform_case(path) for path in sorted((spec_dir / "spec").glob(f"*/{CASE_MANIFEST}")))
