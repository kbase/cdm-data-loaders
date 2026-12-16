# CDM Data Loaders Changelog

- [CDM Data Loaders Changelog](#cdm-data-loaders-changelog)
    - [v0.1.15](#v0115)
      - [Added](#added)
      - [Changed](#changed)
      - [Removed](#removed)
      - [Fixed](#fixed)
    - [v0.1.14](#v0114)
      - [Added](#added-1)
      - [Changed](#changed-1)
      - [Removed](#removed-1)
    - [v0.1.13](#v0113)
      - [Added](#added-2)
      - [Changed](#changed-2)
      - [Removed](#removed-2)
    - [v0.1.12](#v0112)
    - [v0.1.11](#v0111)
    - [v0.1.10](#v0110)
    - [v0.1.9](#v019)
    - [v0.1.8](#v018)
    - [v0.1.7](#v017)
    - [v0.1.6](#v016)
    - [v0.1.5](#v015)
    - [v0.1.4](#v014)
    - [v0.1.3](#v013)
    - [v0.1.2](#v012)
    - [v0.1.1](#v011)
    - [v0.1.0](#v010)


### v0.1.15

#### Added
- **CDM Task Service workflow**: Added `cts_ingest_submit`, `cts_collect_outputs`, and `cts_reconcile_upload` CLIs for submitting ingestion jobs, collecting verified S3 outputs and logs, and reconciling uploads. `cts_collect_outputs` can retry failed jobs from a previous collection report (#442, #443).
- **GTDB pipelines**: Added `gtdb` for multi-table GTDB tabular ingestion and `gtdb_release` for complete local or remote release directories, including GTDB/NCBI comparison workbooks. Both pipelines attach release identifiers to GTDB metadata and taxonomy records (#414, #427, #436, #447).
- **GTDB spreadsheet extraction**: Added `gtdb_ncbi_xls` to split comparison workbooks into per-rank CSV files on local or remote filesystems (#396, #425, #427).
- **XSV ingestion**: Added ingestion of multiple directories whose files use different schemas through `--entity-schemas`; simplified validation with the unified XSV configuration model and standalone `xsv_clean_validate` CLI (#397, #398, #421).
- **XSV configuration**: Added `$ref` support, ordered `x-headers`, and a published `x-xsv-config` metaschema (#365, #392, #418).
- **Polaris schema management**: Added `apply_polaris_schema_definitions` to synchronize PyArrow table and field definitions with Polaris and initialize tables (#374, #424).
- **PyArrow transforms**: Added reusable transforms for column prefixes, regular-expression parsing and replacement, ISO dates, booleans, null sentinels, list splitting, and column operations (#423).
- **Pipeline observability**: Added `file_listing.txt` alongside pipeline reports to record ingested source files (#442).
- **Remote output paths**: Added fsspec URL support for output settings used by standalone preprocessing tools (#414).
- **Lakehouse development environment**: Added Docker Compose services for Ceph, Polaris, and supporting authentication setup (#390).
- **GFF validation**: Added constant choices for GFF strand and phase fields (#393).

#### Changed
- **Pipeline settings**: Renamed `--use-destination` to `--destination` and `--use-output-dir-for-pipeline-metadata` to `--preserve-pipeline-metadata`; shortened common CLI aliases and schema-loading options (#414, #441).
- **XSV headers**: Replaced the `x-has-header` schema property and corresponding settings with `x-has-header-line` and `has_header_line` (#417).
- **XML element text**: Changed the parsed text-content key from `#text` to `__text` to avoid collisions with XML attributes named `text` (#439).
- **Python JSONL ingestion**: Uses direct Pydantic-to-PyArrow coercion instead of intermediate record dictionaries (#378).
- **NCBI assembly summaries**: Downloads assembly summary metadata over HTTPS (#422).
- **Repository architecture**: Reorganized pipelines, converters, coercion, I/O, validation, datasets, CLIs, and documentation macros; added specification-driven tests for converters, transforms, and pipelines (#365, #367, #375, #379, #381, #431).
- **Dependencies**: Updated runtime, test, and documentation dependencies and replaced hand-written code formatting with Ruff (#416, #426).

#### Removed
- **Pipeline partitioning**: Removed output-hint partitioning support (#382).

#### Fixed
- **Large S3 copies**: Uses multipart copy for large objects and requests full-object CRC64NVME checksums for multipart copies (#445, #446).
- **File loggers**: Creates missing parent directories for configured log files (#440).
- **Test isolation**: Fixed global-state leakage between tests and replaced legacy golden tests with focused test cases (#367, #369, #376, #444).

### v0.1.14

#### Added
- **NCBI Datasets pipeline**: Added the `ncbi_datasets` CLI with schema-based annotation and dataset report ingestion and filtering (#349).
- **Iceberg output**: Added `iceberg` as a `--loader-file-format` option for schema-aware tabular output (#351).
- **File preprocessing**: Added configurable pipeline-wide and per-table file preprocessors, including MD5 sidecar validation in BSD, GNU, and bare-digest formats (#348).
- **Schema converter CLIs**: Added `xsd_to_pyarrow`, `pyiceberg_to_jsonschema`, and `pyiceberg_to_linkml`; reorganized converter readers and emitters around a shared intermediate representation (#350, #356, #358).
- **Pipeline specifications**: Added executable specifications for JSONL, XML, XML-to-dict, and XSV pipelines, including expected outputs and rejection cases (#359).
- **Property-based tests**: Added Hypothesis tests for schema converters (#347).

#### Changed
- **Remote input directories**: Extended `--input-dir` to accept local paths and fsspec URLs such as S3 (#352).
- **CTS file globs**: Added CTS wildcard tokens such as `__STAR__` and `__GLOBSTAR__` for file selection (#360).
- **XSV reading**: Replaced hand-translated JSON Schema-to-DuckDB conversion with schema-driven XSV reading and validation (#359).
- **JSONL output**: Writes row dictionaries for JSONL output instead of converting records through PyArrow (#353).
- **Documentation**: Migrated the documentation site to Zensical and expanded converter and pipeline specifications (#361).

#### Removed
- **NCBI REST API pipeline**: Removed the `ncbi_rest_api` CLI and pipeline (#353).

### v0.1.13

#### Added
- **Schema-to-PyArrow converters**: Generate PyArrow schemas and coerce records from XSD ([`xsd_to_pyarrow.py`](src/cdm_data_loaders/converters/xsd_to_pyarrow.py)), JSON Schema ([`jsonschema_to_pyarrow.py`](src/cdm_data_loaders/converters/jsonschema_to_pyarrow.py)), and Pydantic v2 models ([`pydantic_to_pyarrow.py`](src/cdm_data_loaders/converters/pydantic_to_pyarrow.py)), or emit standalone Python schema modules via [`scripts/gen_pyarrow_schema.py`](scripts/gen_pyarrow_schema.py).
- **Custom table transforms**: Added `--transforms-module` and `--output-schemas-module` CLI parameters ([`core/transforms.py`](src/cdm_data_loaders/core/transforms.py)) to JSONL, XML, and XSV pipelines for record filtering, transformation, multi-table splitting, and PyArrow schema overrides.
- **Level-based XML ingestion**: Added `--level` to [`XmlToPyArrowSettings`](src/cdm_data_loaders/pipelines/xmltopyarrow/settings.py) to extract multiple XML element types at a specified tree depth into separate tables.
- **PubMed pipeline**: Added the `pubmed` CLI entrypoint ([`PubMedXmlToPyArrowSettings`](src/cdm_data_loaders/pipelines/xmltopyarrow/settings.py)) and bundled PubMed XSD and PyArrow schemas ([`pubmed.xsd`](src/cdm_data_loaders/schemas/pubmed/pubmed.xsd), [`schemas/pubmed/schema.py`](src/cdm_data_loaders/schemas/pubmed/schema.py)).
- **Cluster-specific UniRef entrypoints**: Replaced `uniref` and `uniref_cdm` CLIs with `uniref50`, `uniref90`, `uniref100` ([`pipelines/xmltopyarrow/pipeline.py`](src/cdm_data_loaders/pipelines/xmltopyarrow/pipeline.py)) and `uniref50_cdm`, `uniref90_cdm`, `uniref100_cdm` ([`pipelines/uniref_cdm.py`](src/cdm_data_loaders/pipelines/uniref_cdm.py)).
- **Remote filesystem input**: XML, JSONL, and XSV readers accept remote filesystem inputs (such as S3) in addition to local paths ([`pipelines/core.py`](src/cdm_data_loaders/pipelines/core.py), [`utils/file_items.py`](src/cdm_data_loaders/utils/file_items.py)).
- **Documentation**: Added MkDocs site ([`mkdocs.yml`](mkdocs.yml)), CLI reference ([`docs/cli_reference.md`](docs/cli_reference.md)), table transforms guide ([`docs/table_transforms.md`](docs/table_transforms.md)), and schema-to-PyArrow converter specifications.

#### Changed
- **Pipeline reports and source paths**: `report.txt` lists ingested files ([`pipelines/core.py`](src/cdm_data_loaders/pipelines/core.py)), and `source_file` (UniProt/UniRef) and `_rejected.file` (XSV) record paths relative to `--input-dir`.
- **JSONL PyArrow schemas**: `jsonlines_jsonschema` and `jsonlines_pydantic` derive PyArrow output schemas from the input validation schemas by default ([`pipelines/jsonlines/settings.py`](src/cdm_data_loaders/pipelines/jsonlines/settings.py)).

#### Removed
- **Pipelines and CLIs**: Removed the `xml2db` pipeline, `pdb_manifest` pipeline, and `hello_world` CLI ([`pyproject.toml`](pyproject.toml)).
- **JSONL `--table-names` flag**: Removed `--table-names` from JSONL pipelines; table names come from the schema registry or `--transforms-module` ([`pipelines/jsonlines/settings.py`](src/cdm_data_loaders/pipelines/jsonlines/settings.py)).
### v0.1.12

- Dedicated UniProt and UniRef XML import pipelines using custom XSD-aware XML-to-JSON converter.

### v0.1.11

- Preliminary XSV, XML, and JSONLines importers

### v0.1.10

- Add in the ability to configure loggers using a file
- Bugfix for UniProt pipeline

### v0.1.9

- Splitting out NCBI REST API pipeline into annotation and dataset components.
- NCBI FTP pipeline and accompanying notebooks added.

### v0.1.8

- Add rotating file log handler for easier debugging.

### v0.1.7

- Add in AllTheBacteria file download client.

### v0.1.6

- Make NCBI REST API client more resilient to errors and ensure existing imports are not lost.

### v0.1.5

- Add batch size parameter to the NCBI REST API interface.


### v0.1.4

- Add in NCBI REST API interface.


### v0.1.3

- Add in file batcher for use with file-based importers.


### v0.1.2

- Update XML File Splitter to use the latest version, which includes the `gzip` parameter.

### v0.1.1

- Add [XML File Splitter](https://github.com/ialarmedalien/xml_file_splitter) to the container.

### v0.1.0

- Initial release.
