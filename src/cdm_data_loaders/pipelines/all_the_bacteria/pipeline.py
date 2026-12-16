"""DLT pipeline orchestration for AllTheBacteria bulk OSF downloads."""

import copy
from collections.abc import Generator
from typing import Any

import dlt
from dlt.common.pipeline import LoadInfo
from dlt.extract.items import DataItemWithMeta
from dlt.extract.resource import DltResource

from cdm_data_loaders.core.cli import CliRunner
from cdm_data_loaders.core.filesystem import build_file_ingest_kwargs
from cdm_data_loaders.datasets.all_the_bacteria.osf import (
    DATASET_NAME,
    download_osf_files,
    download_osf_index_tsv,
    iter_atb_download_links,
)
from cdm_data_loaders.pipelines.all_the_bacteria.settings import AtbSettings
from cdm_data_loaders.pipelines.runner import run_pipeline


@dlt.resource(name="atb_file_list")
def atb_file_list(settings: AtbSettings) -> Generator[list[dict[str, Any]]]:
    """Generate 1-item batches of matching ATB files from the OSF index TSV.

    :param AtbSettings settings: pipeline configuration
    :yield Generator[list[dict[str, Any]], None, None]: single-file batches for parallel fan-out
    """
    atb_files_tsv = download_osf_index_tsv(settings.raw_data_dir)
    for batch in iter_atb_download_links(atb_files_tsv, settings.pattern_matches):
        if isinstance(batch, list) and len(batch) > 1:
            for row in batch:
                yield [row]
        else:
            yield batch


@dlt.transformer(name="file_downloader", data_from=atb_file_list, parallelized=True)
def file_downloader(
    atb_file_list: list[dict[str, Any]],
    settings: AtbSettings,
) -> Generator[DataItemWithMeta]:
    """Download ATB file batches on worker threads.

    :param list[dict[str, Any]] atb_file_list: batch of file descriptors to download
    :param AtbSettings settings: pipeline configuration
    :yield Generator[DataItemWithMeta, None, None]: ``DataItemWithMeta`` marked for ``downloaded_files``
    """
    successful_downloads = download_osf_files(settings.raw_data_dir, atb_file_list)
    yield dlt.mark.with_table_name(successful_downloads, "downloaded_files")


def run_atb_pipeline(settings: AtbSettings) -> LoadInfo | None:
    """Run the AllTheBacteria pipeline.

    :param AtbSettings settings: configuration for the pipeline
    :return LoadInfo | None: DLT ``LoadInfo`` or ``None``
    """
    if isinstance(atb_file_list, DltResource) and isinstance(file_downloader, DltResource):
        file_list_resource, downloader_resource = copy.deepcopy((atb_file_list, file_downloader))
    else:
        file_list_resource, downloader_resource = atb_file_list, file_downloader
    file_list_resource.bind(settings)
    downloader_resource.bind(settings)

    return run_pipeline(
        settings=settings,
        resource=downloader_resource,
        destination_kwargs={"max_table_nesting": 0},
        **build_file_ingest_kwargs(settings, DATASET_NAME),
    )


cli = CliRunner(AtbSettings, run_atb_pipeline)

if __name__ == "__main__":
    cli()
