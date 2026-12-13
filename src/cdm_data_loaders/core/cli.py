"""Generic CLI entry-point runner and specification error base class."""

from collections.abc import Callable
from dataclasses import dataclass
from logging import Logger, getLogger

from pydantic import ValidationError
from pydantic_settings import CliApp, SettingsError

from cdm_data_loaders.core.settings import LoggerSettings
from cdm_data_loaders.utils.logging import init_logger

logger: Logger = getLogger(__name__)


@dataclass(frozen=True, slots=True)
class CliRunner[S: LoggerSettings, R = None]:
    """Console-script entry point binding a ``LoggerSettings`` subclass to an action callable.

    :param type[S] settings_cls: Pydantic settings class instantiated from CLI flags and environment variables
    :param Callable[[S], R] action_fn: callable invoked with the instantiated settings object
    """

    settings_cls: type[S]
    action_fn: Callable[[S], R]

    @property
    def pipeline_fn(self) -> Callable[[S], R]:
        """Return ``action_fn`` for pipeline runner introspection.

        :return Callable[[S], R]: bound action or pipeline callable
        """
        return self.action_fn

    def __call__(self) -> None:
        """Parse ``sys.argv`` and execute ``action_fn``, returning ``None`` so the process exits with code 0.

        :return None: ``None``
        """
        self.run()

    def run(self, cli_args: list[str] | None = None, **settings_kwargs: object) -> R:
        """Parse ``cli_args`` (default ``sys.argv[1:]``), execute ``action_fn``, and return its result.

        :param list[str] | None cli_args: command-line arguments, or ``None`` to read ``sys.argv[1:]``
        :param object settings_kwargs: additional keyword overrides forwarded to ``CliApp.run``
        :return R: return value from ``action_fn``
        :raises <bare>: if the handled exception cannot be processed
        """
        try:
            settings = CliApp.run(self.settings_cls, cli_args=cli_args, **settings_kwargs)
            init_logger(settings.log_config_file)
        except (SettingsError, ValidationError, ValueError):
            logger.exception("Error initialising config")
            raise
        except Exception:
            logger.exception("Unexpected error setting up config")
            raise
        return self.action_fn(settings)
