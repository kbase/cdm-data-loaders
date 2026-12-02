"""XML to dictionary pipeline for the KBase CTS."""

from dlt.common.pipeline import LoadInfo

from cdm_data_loaders.core.cli import CliRunner
from cdm_data_loaders.pipelines.xml_common import run_xml_file_pipeline
from cdm_data_loaders.pipelines.xmltodict.processors import process_xml_file_to_dict
from cdm_data_loaders.pipelines.xmltodict.settings import PIPELINE_NAME, XmlToDictSettings


def run_xmltodict_pipeline(settings: XmlToDictSettings) -> LoadInfo | None:
    """Run the XML to dict pipeline on matching files in settings.input_dir.

    :param settings: pipeline configuration
    :type  settings: XmlToDictSettings
    :return: DLT pipeline ``LoadInfo`` or ``None``
    :rtype: LoadInfo | None
    """
    return run_xml_file_pipeline(
        settings,
        process_xml_file_to_dict,
        reader_name="xmltodict_reader",
        pipeline_name=PIPELINE_NAME,
    )


cli = CliRunner(XmlToDictSettings, run_xmltodict_pipeline)


if __name__ == "__main__":
    cli()
