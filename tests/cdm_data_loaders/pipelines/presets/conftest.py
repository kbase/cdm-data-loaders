"""Shared fixtures for ``tests/cdm_data_loaders/pipelines/presets``."""

from typing import Any

import pytest
from frozendict import frozendict

from cdm_data_loaders.core.fields import (
    FILE_GLOB,
    LOADER_FILE_FORMAT,
    PREPROCESSORS_MODULE,
    LoaderFileFormatEnum,
)
from cdm_data_loaders.pipelines.presets.gtdb import DEFAULT_GTDB_FILE_GLOB
from cdm_data_loaders.pipelines.presets.gtdb_release import DERIVED_DIR_NAME, RELEASE
from cdm_data_loaders.pipelines.presets.uniprot_cdm import (
    UNIPROT_LOG_INTERVAL,
    UniProtSettings,
    UniRefCdmSettings,
)
from cdm_data_loaders.pipelines.presets.uniprot_idmapping import (
    DEFAULT_IDMAPPING_FILE_GLOB,
)
from cdm_data_loaders.pipelines.presets.uniprot_xml import UNIPROT_XSD_FILE, UNIREF_XSD_FILE
from cdm_data_loaders.schemas.uniprot.idmapping.schema import IDMAPPING_SCHEMA_FILE
from tests.helpers.fixtures_uniprot import (
    UNIREF_CDM_VARIANTS,
    UniRefCliRunner,
)


@pytest.fixture
def uniprot_settings(test_defaults: dict[str, Any]) -> UniProtSettings:
    """Provide a minimal valid ``UniProtSettings`` object.

    :param dict[str, Any] test_defaults: Shared minimal pipeline settings dictionary.
    :return UniProtSettings: Validated ``UniProtSettings`` instance.
    """
    return UniProtSettings(**test_defaults)


@pytest.fixture
def test_uniprot_settings(test_cts_settings: frozendict[str, Any]) -> frozendict[str, Any]:
    """Return raw ``UniProtSettings`` dictionary extending ``test_cts_settings``.

    :param frozendict[str, Any] test_cts_settings: Shared raw CTS settings dictionary.
    :return frozendict[str, Any]: Frozen dictionary of raw field values.
    """
    return frozendict(
        {
            **test_cts_settings,
            FILE_GLOB: "*.xml*",
            LOADER_FILE_FORMAT: "parquet",
            PREPROCESSORS_MODULE: "cdm_data_loaders.core.md5_preprocessor",
            "xsd_file": str(UNIPROT_XSD_FILE),
            "max_recursion_depth": 2,
            "log_interval": UNIPROT_LOG_INTERVAL,
        }
    )


@pytest.fixture
def test_uniprot_settings_reconciled(test_cts_settings_reconciled: frozendict[str, Any]) -> frozendict[str, Any]:
    """Return reconciled ``UniProtSettings`` dictionary extending ``test_cts_settings_reconciled``.

    :param frozendict[str, Any] test_cts_settings_reconciled: Shared reconciled CTS settings dictionary.
    :return frozendict[str, Any]: Frozen dictionary of expected validated field values.
    """
    return frozendict(
        {
            **test_cts_settings_reconciled,
            FILE_GLOB: "*.xml*",
            LOADER_FILE_FORMAT: LoaderFileFormatEnum.PARQUET,
            PREPROCESSORS_MODULE: "cdm_data_loaders.core.md5_preprocessor",
            "xsd_file": UNIPROT_XSD_FILE,
            "max_recursion_depth": 2,
            "log_interval": UNIPROT_LOG_INTERVAL,
        }
    )


@pytest.fixture
def test_uniref_cdm_settings(test_cts_settings: frozendict[str, Any]) -> frozendict[str, Any]:
    """Return raw ``UniRefCdmSettings`` dictionary extending ``test_cts_settings``.

    :param frozendict[str, Any] test_cts_settings: Shared raw CTS settings dictionary.
    :return frozendict[str, Any]: Frozen dictionary of raw field values.
    """
    return frozendict(
        {
            **test_cts_settings,
            LOADER_FILE_FORMAT: "parquet",
            FILE_GLOB: "*.xml*",
            PREPROCESSORS_MODULE: "cdm_data_loaders.core.md5_preprocessor",
            "xsd_file": str(UNIREF_XSD_FILE),
            "max_recursion_depth": 2,
        }
    )


@pytest.fixture
def test_uniref_cdm_settings_reconciled(test_cts_settings_reconciled: frozendict[str, Any]) -> frozendict[str, Any]:
    """Return reconciled ``UniRefCdmSettings`` dictionary extending ``test_cts_settings_reconciled``.

    :param frozendict[str, Any] test_cts_settings_reconciled: Shared reconciled CTS settings dictionary.
    :return frozendict[str, Any]: Frozen dictionary of expected validated field values.
    """
    return frozendict(
        {
            **test_cts_settings_reconciled,
            LOADER_FILE_FORMAT: LoaderFileFormatEnum.PARQUET,
            FILE_GLOB: "*.xml*",
            PREPROCESSORS_MODULE: "cdm_data_loaders.core.md5_preprocessor",
            "xsd_file": UNIREF_XSD_FILE,
            "max_recursion_depth": 2,
        }
    )


@pytest.fixture(params=UNIREF_CDM_VARIANTS, ids=[name for _, _, name, _ in UNIREF_CDM_VARIANTS])
def uniref_cdm_variant(
    request: pytest.FixtureRequest,
) -> tuple[type[UniRefCdmSettings], UniRefCliRunner, str, str]:
    """Yield each UniRef CDM variant tuple in turn.

    :param pytest.FixtureRequest request: Active pytest fixture request.
    :return tuple[type[UniRefCdmSettings], UniRefCliRunner, str, str]: Variant tuple ``(settings_cls, cli_runner, cli_name, protocol)``.
    """
    return request.param


@pytest.fixture
def uniref_settings(
    uniref_cdm_variant: tuple[type[UniRefCdmSettings], UniRefCliRunner, str, str],
    test_defaults: dict[str, Any],
) -> UniRefCdmSettings:
    """Provide a minimal valid ``UniRefCdmSettings`` instance for each UniRef CDM variant.

    :param tuple[type[UniRefCdmSettings], UniRefCliRunner, str, str] uniref_cdm_variant: Active UniRef CDM variant tuple.
    :param dict[str, Any] test_defaults: Shared minimal pipeline settings dictionary.
    :return UniRefCdmSettings: Validated ``UniRefCdmSettings`` instance.
    """
    settings_cls, _, _, _ = uniref_cdm_variant
    return settings_cls(**test_defaults)


@pytest.fixture
def test_uniprot_idmapping_settings(test_cts_settings: frozendict[str, Any]) -> frozendict[str, Any]:
    """Provide raw ``UniProtIdMappingSettings`` field values extending ``test_cts_settings``.

    :param frozendict[str, Any] test_cts_settings: Shared raw CTS settings dictionary.
    :return frozendict[str, Any]: Raw settings mapping covering every field on ``UniProtIdMappingSettings``.
    """
    return frozendict(
        {
            **test_cts_settings,
            FILE_GLOB: DEFAULT_IDMAPPING_FILE_GLOB,
            LOADER_FILE_FORMAT: "parquet",
            PREPROCESSORS_MODULE: "cdm_data_loaders.core.md5_preprocessor",
            "schema_file": str(IDMAPPING_SCHEMA_FILE),
        }
    )


@pytest.fixture
def test_uniprot_idmapping_settings_reconciled(
    test_cts_settings_reconciled: frozendict[str, Any],
) -> frozendict[str, Any]:
    """Provide reconciled ``UniProtIdMappingSettings`` field values extending ``test_cts_settings_reconciled``.

    :param frozendict[str, Any] test_cts_settings_reconciled: Shared reconciled CTS settings dictionary.
    :return frozendict[str, Any]: Expected validated field values on ``UniProtIdMappingSettings``.
    """
    return frozendict(
        {
            **test_cts_settings_reconciled,
            FILE_GLOB: DEFAULT_IDMAPPING_FILE_GLOB,
            LOADER_FILE_FORMAT: LoaderFileFormatEnum.PARQUET,
            PREPROCESSORS_MODULE: "cdm_data_loaders.core.md5_preprocessor",
            "schema_file": IDMAPPING_SCHEMA_FILE,
        }
    )


@pytest.fixture
def test_gtdb_settings(test_cts_settings: frozendict[str, Any]) -> frozendict[str, Any]:
    """Provide raw ``GtdbSettings`` field values extending ``test_cts_settings``.

    :param frozendict[str, Any] test_cts_settings: Shared raw CTS settings dictionary.
    :return frozendict[str, Any]: Raw settings mapping covering every field on ``GtdbSettings``.
    """
    return frozendict(
        {
            **test_cts_settings,
            FILE_GLOB: DEFAULT_GTDB_FILE_GLOB,
            RELEASE: "232.0",
            LOADER_FILE_FORMAT: "parquet",
            PREPROCESSORS_MODULE: "cdm_data_loaders.core.md5_preprocessor",
        }
    )


@pytest.fixture
def test_gtdb_settings_reconciled(test_cts_settings_reconciled: frozendict[str, Any]) -> frozendict[str, Any]:
    """Provide reconciled ``GtdbSettings`` field values extending ``test_cts_settings_reconciled``.

    :param frozendict[str, Any] test_cts_settings_reconciled: Shared reconciled CTS settings dictionary.
    :return frozendict[str, Any]: Expected validated field values on ``GtdbSettings``.
    """
    return frozendict(
        {
            **test_cts_settings_reconciled,
            FILE_GLOB: DEFAULT_GTDB_FILE_GLOB,
            RELEASE: "232.0",
            LOADER_FILE_FORMAT: LoaderFileFormatEnum.PARQUET,
            PREPROCESSORS_MODULE: "cdm_data_loaders.core.md5_preprocessor",
        }
    )


@pytest.fixture
def test_gtdb_release_settings(test_gtdb_settings: frozendict[str, Any]) -> frozendict[str, Any]:
    """Provide raw ``GtdbReleaseSettings`` field values extending ``test_gtdb_settings``.

    :param frozendict[str, Any] test_gtdb_settings: Shared raw ``GtdbSettings`` dictionary.
    :return frozendict[str, Any]: Raw settings mapping covering every field on ``GtdbReleaseSettings``.
    """
    return frozendict(
        {
            **test_gtdb_settings,
            RELEASE: "232.0",
        }
    )


@pytest.fixture
def test_gtdb_release_settings_reconciled(
    test_gtdb_settings_reconciled: frozendict[str, Any],
) -> frozendict[str, Any]:
    """Provide reconciled ``GtdbReleaseSettings`` field values extending ``test_gtdb_settings_reconciled``.

    :param frozendict[str, Any] test_gtdb_settings_reconciled: Shared reconciled ``GtdbSettings`` dictionary.
    :return frozendict[str, Any]: Expected validated field values on ``GtdbReleaseSettings``.
    """
    return frozendict(
        {
            **test_gtdb_settings_reconciled,
            RELEASE: "232.0",
            "derived_dir": test_gtdb_settings_reconciled["output_dir"] / DERIVED_DIR_NAME,
        }
    )
