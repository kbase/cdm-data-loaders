"""GTDB dataset preprocessing utilities and ingestion hooks.

Provides :mod:`cdm_data_loaders.datasets.gtdb.gtdb_ncbi_xls` for validating and
extracting multipage GTDB/NCBI taxonomy comparison Excel workbooks into TSV
files, and :mod:`cdm_data_loaders.datasets.gtdb.hooks` for the multi-XSV
``gtdb`` ingestion pipeline. The console entry point is implemented in
:mod:`cdm_data_loaders.cli.gtdb_ncbi_xls`.
"""
