"""Generic CLI entry-point runner and specification error base class."""

import sys
from collections.abc import Callable, Sequence
from dataclasses import dataclass
from logging import Logger, getLogger
from pathlib import Path

from pydantic import BaseModel, ValidationError
from pydantic_settings import CliApp, SettingsError

from cdm_data_loaders.core.settings import LoggerSettings
from cdm_data_loaders.utils.logging import init_logger

logger: Logger = getLogger(__name__)


@dataclass(frozen=True, slots=True)
class CliRunner[S: LoggerSettings, R = None]:
    """Console-script entry point binding a ``LoggerSettings`` subclass to an action callable.

    :param type[S] settings_cls: Pydantic settings class instantiated from CLI flags and environment variables
    :param Callable[[S], R] action_fn: callable invoked with the instantiated settings object
    :param Callable[[R], int] | None exit_code_fn: optional callable mapping the action return value to a process exit code
    """

    settings_cls: type[S]
    action_fn: Callable[[S], R]
    exit_code_fn: Callable[[R], int] | None = None

    @property
    def pipeline_fn(self) -> Callable[[S], R]:
        """Return ``action_fn`` for pipeline runner introspection.

        :return Callable[[S], R]: bound action or pipeline callable
        """
        return self.action_fn

    def __call__(self) -> None:
        """Parse ``sys.argv`` and execute ``action_fn``, exiting non-zero when ``exit_code_fn`` returns one.

        :return None: ``None``
        :raises SystemExit: with the non-zero exit code returned by ``exit_code_fn``
        """
        code = self.main()
        if code != 0:
            raise SystemExit(code)

    def run(self, cli_args: Sequence[str] | None = None, **settings_kwargs: object) -> R:
        """Parse ``cli_args`` (default ``sys.argv[1:]``), execute ``action_fn``, and return its result.

        :param Sequence[str] | None cli_args: command-line arguments, or ``None`` to read ``sys.argv[1:]``
        :param object settings_kwargs: additional keyword overrides forwarded to ``CliApp.run``
        :return R: return value from ``action_fn``
        :raises <bare>: if the handled exception cannot be processed
        """
        args_list = list(cli_args) if cli_args is not None else None
        try:
            settings = CliApp.run(self.settings_cls, cli_args=args_list, **settings_kwargs)
            init_logger(settings.log_config_file)
        except (SettingsError, ValidationError, ValueError):
            logger.exception("Error initialising config")
            raise
        except Exception:
            logger.exception("Unexpected error setting up config")
            raise
        return self.action_fn(settings)

    def main(self, argv: Sequence[str] | None = None) -> int:
        """Parse ``argv``, execute ``action_fn``, and return an integer process exit code.

        :param Sequence[str] | None argv: CLI argument sequence (defaults to ``sys.argv[1:]`` when ``None``)
        :return int: exit code ``0`` when ``exit_code_fn`` is unset, else ``exit_code_fn(result)``
        """
        result = self.run(cli_args=argv)
        return self.exit_code_fn(result) if self.exit_code_fn is not None else 0


def emit_json_model(model: BaseModel, output_path: Path | None = None) -> None:
    """Serialize ``model`` as indented JSON to ``stdout`` and optionally write it to ``output_path``.

    :param BaseModel model: Pydantic model instance to serialize
    :param Path | None output_path: optional local file path where the JSON payload is written
    :return None: ``None``
    """
    payload = model.model_dump_json(indent=2)
    if output_path is not None:
        output_path.parent.mkdir(parents=True, exist_ok=True)
        output_path.write_text(f"{payload}\n", encoding="utf-8")
    sys.stdout.write(f"{payload}\n")
