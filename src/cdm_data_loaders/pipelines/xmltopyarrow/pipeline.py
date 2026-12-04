"""XML to PyArrow pipeline for the KBase CTS."""

from dlt.common.pipeline import LoadInfo

from cdm_data_loaders.core.cli import CliRunner
from cdm_data_loaders.pipelines.xml_common import run_xml_file_pipeline
from cdm_data_loaders.pipelines.xmltopyarrow.processors import process_xml_file_to_pyarrow
from cdm_data_loaders.pipelines.xmltopyarrow.settings import (
    PIPELINE_NAME,
    XmlToPyArrowSettings,
)


def run_xmltopyarrow_pipeline(settings: XmlToPyArrowSettings) -> LoadInfo | None:
    """Run the XML to PyArrow pipeline on matching files in ``settings.input_dir``.

    :param settings: pipeline configuration
    :type settings: XmlToPyArrowSettings
    :return: DLT pipeline ``LoadInfo`` or ``None``
    :rtype: LoadInfo | None
    """
    return run_xml_file_pipeline(
        settings,
        process_xml_file_to_pyarrow,
        reader_name="xmltopyarrow_reader",
        pipeline_name=PIPELINE_NAME,
    )


cli = CliRunner(XmlToPyArrowSettings, run_xmltopyarrow_pipeline)

if __name__ == "__main__":
    cli()
