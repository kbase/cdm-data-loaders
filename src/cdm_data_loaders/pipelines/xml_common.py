"""Shared XML CLI shortcuts, globs, base settings, and streaming batch processors for XML pipelines."""

import functools
from collections.abc import Callable, Generator, Iterable
from logging import Logger, getLogger
from typing import Annotated, Any, Final, Protocol

from dlt.common.pipeline import LoadInfo
from dlt.common.storages.fsspec_filesystem import FileItemDict
from dlt.extract.items import DataItemWithMeta
from frozendict import frozendict
from lxml.etree import Element
from pydantic import Field, FilePath
from pydantic_settings import SettingsConfigDict

from cdm_data_loaders.core.buffer import BufferSettings, DictBuffer
from cdm_data_loaders.core.fields import (
    FILE_GLOB,
    FileGlob,
    TableName,
    file_glob_description,
)
from cdm_data_loaders.core.file_items import FileSource, source_id, source_url
from cdm_data_loaders.core.filesystem import build_file_ingest_kwargs, build_per_file_filesystem_resource
from cdm_data_loaders.core.registry import TableTransformFn, TransformContext
from cdm_data_loaders.core.settings import (
    FILE_FORMAT_CLI_SHORTCUTS,
    FileFormatIngestSettings,
    default_settings_with_shortcuts,
)
from cdm_data_loaders.core.transforms.routing import route_and_coerce_record
from cdm_data_loaders.core.transforms.settings_mixin import TransformSettingsMixin
from cdm_data_loaders.pipelines.runner import run_pipeline
from cdm_data_loaders.readers.xml import clear_xml_element, stream_elements
from cdm_data_loaders.utils.pydantic_utils import StrippedNonEmptyStr

logger: Logger = getLogger(__name__)

DEFAULT_XML_FILE_GLOB: Final[str] = "*.xml*"
XML_GZ_FILE_GLOB: Final[str] = "*.xml.gz"

XML_CLI_SHORTCUTS: Final[frozendict[str, str]] = frozendict(
    {
        **FILE_FORMAT_CLI_SHORTCUTS,
        FILE_GLOB: "g",
    }
)

XmlTag = Annotated[
    StrippedNonEmptyStr,
    Field(
        description="XML tag to capture the contents of",
    ),
]
XsdFile = Annotated[
    FilePath,
    Field(
        description="Path to the XSD file describing the XML documents to be imported.",
    ),
]


class XmlIngestSettings(FileFormatIngestSettings):
    """Configuration for ``dlt`` pipelines that import XML files."""

    model_config: SettingsConfigDict = default_settings_with_shortcuts(cli_shortcuts=XML_CLI_SHORTCUTS)

    file_glob: Annotated[
        FileGlob,
        Field(
            default=DEFAULT_XML_FILE_GLOB,
            description=file_glob_description("Glob pattern for XML files"),
        ),
    ]


class SingleTableXmlIngestSettings(XmlIngestSettings, TransformSettingsMixin):
    """Configuration for ``dlt`` pipelines that import XML elements into a single target table."""

    table_name: TableName
    xml_tag: XmlTag


class SingleTagXmlSettings(BufferSettings, Protocol):
    """Settings protocol for single-tag XML file processors."""

    @property
    def table_name(self) -> str | None:
        """Target output table name."""
        ...

    @property
    def xml_tag(self) -> str | None:
        """XML tag name to stream."""
        ...

    @property
    def log_interval(self) -> int:
        """Entry interval for debug progress logs."""
        ...

    def get_table_transform(self, table_name: str) -> TableTransformFn | None:
        """Return configured transform callable for ``table_name``, if any.

        :param str table_name: target table name
        :return TableTransformFn | None: configured transform callable or ``None``
        """
        ...


def _log_interval_progress(n_entries: int, log_interval: int) -> None:
    """Log the processed-entry count every ``log_interval`` elements.

    :param int n_entries: Zero-based index of the processed entry.
    :param int log_interval: Entry interval at which progress is logged.
    """
    if (n_entries + 1) % log_interval == 0:
        logger.debug("Processed %d entries", n_entries + 1)


def _log_interval_final(n_entries: int, file_path: FileSource, log_interval: int) -> None:
    """Log the trailing entry count if the final checkpoint was not an interval boundary.

    :param int n_entries: Zero-based index of the last processed entry (``-1`` if empty).
    :param FileSource file_path: Input XML file source.
    :param int log_interval: Entry interval at which progress is logged.
    """
    if n_entries >= 0 and (n_entries + 1) % log_interval != 0:
        logger.debug("Processed %d entries from %s", n_entries + 1, source_id(file_path))


def stream_and_buffer_element_iter(
    file_path: FileSource,
    elements: Iterable[Element],
    log_interval: int,
    buffer: DictBuffer,
    buffer_element_fn: Callable[[Element], Iterable[DataItemWithMeta]],
) -> Generator[DataItemWithMeta]:
    """Iterate over streamed XML ``elements``, buffer parsed items, log progress, and flush.

    :param FileSource file_path: Local path or ``dlt`` file item.
    :param Iterable[Element] elements: Iterable of streamed XML elements.
    :param int log_interval: Entry interval at which progress is logged.
    :param DictBuffer buffer: Dictionary or PyArrow batch buffer.
    :param Callable[[Element], Iterable[DataItemWithMeta]] buffer_element_fn: Callback converting an element and adding records to ``buffer``.
    :yield Generator[DataItemWithMeta]: Flushed pages of items or PyArrow tables.
    """
    logger.info("Reading from %s", source_url(file_path))
    n_entries = -1
    for n_entries, element in enumerate(elements):
        flushed_items = list(buffer_element_fn(element))
        clear_xml_element(element)
        yield from flushed_items
        _log_interval_progress(n_entries, log_interval)

    _log_interval_final(n_entries, file_path, log_interval)
    yield from buffer.flush()


def buffer_single_tag_element(
    element: Element,
    *,
    convert_element: Callable[[Element], dict[str, Any] | None],
    transform: TableTransformFn | None,
    buffer: DictBuffer,
    ctx: TransformContext,
) -> Iterable[DataItemWithMeta]:
    """Convert a single-tag XML element and add the resulting rows to ``buffer``.

    :param Element element: Streamed XML element matching ``xml_tag``.
    :param Callable[[Element], dict[str, Any] | None] convert_element: Element-to-dict converter (returns ``None`` to skip).
    :param TableTransformFn | None transform: Optional table transform.
    :param DictBuffer buffer: PyArrow or dictionary batch buffer.
    :param TransformContext ctx: Transform context carrying target table name and source file identifier.
    :return Iterable[DataItemWithMeta]: Flushed table batches, if any.
    """
    parsed_element = convert_element(element)
    if parsed_element is None:
        return ()
    return buffer.add_items(
        route_and_coerce_record(
            parsed_element,
            ctx.table_name,
            transform=transform,
            schema_map=buffer.schema_map,
            source_file=ctx.source_file,
        )
    )


def process_single_tag_xml_file(
    file_path: FileSource,
    settings: SingleTagXmlSettings,
    convert_element: Callable[[Element], dict[str, Any] | None],
    *,
    resolve_default_ns: bool = False,
) -> Generator[DataItemWithMeta]:
    """Stream single-tag XML elements, convert each with ``convert_element``, and yield buffered pages.

    :param FileSource file_path: Local path or ``dlt`` file item.
    :param SingleTagXmlSettings settings: XML pipeline settings carrying ``table_name``, ``xml_tag``, ``log_interval``, and buffer config.
    :param Callable[[Element], dict[str, Any] | None] convert_element: Function converting an XML element into a record dict (or ``None`` to skip).
    :param bool resolve_default_ns: Whether to resolve an unprefixed tag against the file's default namespace.
    :yield Generator[DataItemWithMeta]: Buffered pages of rows or PyArrow tables.
    :raises RuntimeError: if settings.table_name is None or settings.xml_tag is None
    """
    if settings.table_name is None or settings.xml_tag is None:
        err_msg = "Expected table_name and xml_tag when xml_level is not set"
        raise RuntimeError(err_msg)

    transform = settings.get_table_transform(settings.table_name)
    buffer = DictBuffer.from_settings(settings)
    ctx = TransformContext.for_source(settings.table_name, source_id(file_path))
    yield from stream_and_buffer_element_iter(
        file_path=file_path,
        elements=stream_elements(file_path, settings.xml_tag, resolve_default_ns=resolve_default_ns),
        log_interval=settings.log_interval,
        buffer=buffer,
        buffer_element_fn=functools.partial(
            buffer_single_tag_element,
            convert_element=convert_element,
            transform=transform,
            buffer=buffer,
            ctx=ctx,
        ),
    )


def run_xml_file_pipeline[S: XmlIngestSettings](
    settings: S,
    file_processor: Callable[[FileItemDict, S], Iterable[Any]],
    *,
    reader_name: str,
    pipeline_name: str,
) -> LoadInfo | None:
    """Build a sequential per-file XML resource and run it through ``run_pipeline``.

    :param S settings: XML pipeline settings instance
    :param Callable[[FileItemDict, S], Iterable[Any]] file_processor: per-file processor callable accepting ``(file_item, settings)``
    :param str reader_name: name assigned to the dlt transformer resource
    :param str pipeline_name: default dlt pipeline name when ``cli_prog_name`` is unset
    :return LoadInfo | None: DLT pipeline ``LoadInfo`` or ``None``
    """
    resource = build_per_file_filesystem_resource(
        settings,
        file_processor,
        name=reader_name,
        parallelized=False,
    )
    return run_pipeline(
        settings=settings,
        resource=resource,
        **build_file_ingest_kwargs(settings, pipeline_name),
    )
