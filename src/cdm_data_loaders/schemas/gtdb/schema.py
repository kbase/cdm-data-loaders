"""PyArrow schemas and table constants for bundled GTDB XSV tables."""

from pathlib import Path
from typing import Final

import pyarrow as pa

from cdm_data_loaders.utils.arrow_schema import assemble_pyarrow_schema

SCHEMAS_DIR: Final[Path] = Path(__file__).resolve().parent

GTDB_METADATA_TABLE: Final[str] = "gtdb_metadata"
GTDB_TAXONOMY_TABLE: Final[str] = "gtdb_taxonomy"
GTDB_VS_NCBI_TABLE: Final[str] = "gtdb_vs_ncbi"
NCBI_VS_GTDB_TABLE: Final[str] = "ncbi_vs_gtdb"

GTDB_METADATA_SCHEMA_FILE: Final[Path] = SCHEMAS_DIR / "gtdb_metadata.schema.json"
GTDB_TAXONOMY_SCHEMA_FILE: Final[Path] = SCHEMAS_DIR / "gtdb_taxonomy.schema.json"
GTDB_VS_NCBI_SCHEMA_FILE: Final[Path] = SCHEMAS_DIR / "gtdb_vs_ncbi.schema.json"
NCBI_VS_GTDB_SCHEMA_FILE: Final[Path] = SCHEMAS_DIR / "ncbi_vs_gtdb.schema.json"

GTDB_METADATA_STRUCT: Final[pa.StructType] = pa.struct(
    [
        pa.field(
            "accession",
            pa.string(),
            nullable=False,
            metadata={"comment": "Unique genome identifier. Data from NCBI or GTDB.", "jsonschema_type": "string"},
        ),
        pa.field(
            "ambiguous_bases",
            pa.int64(),
            nullable=False,
            metadata={"comment": "Number of ambiguous bases. Data from CheckM.", "jsonschema_type": "integer"},
        ),
        pa.field(
            "checkm2_completeness",
            pa.float64(),
            nullable=False,
            metadata={
                "comment": "Estimated completeness of genome using CheckM v2. Data from CheckM.",
                "jsonschema_type": "number",
            },
        ),
        pa.field(
            "checkm2_contamination",
            pa.float64(),
            nullable=False,
            metadata={
                "comment": "Estimated contamination of genome using CheckM v2. Data from CheckM.",
                "jsonschema_type": "number",
            },
        ),
        pa.field(
            "checkm2_model",
            pa.string(),
            nullable=False,
            metadata={
                "comment": "Model used by CheckM v2 to estimate completeness and contamination. Data from CheckM.",
                "jsonschema_type": "string",
            },
        ),
        pa.field(
            "checkm_completeness",
            pa.float64(),
            nullable=False,
            metadata={"comment": "Estimated completeness of genome. Data from CheckM.", "jsonschema_type": "number"},
        ),
        pa.field(
            "checkm_contamination",
            pa.float64(),
            nullable=False,
            metadata={"comment": "Estimated contamination of genome. Data from CheckM.", "jsonschema_type": "number"},
        ),
        pa.field(
            "checkm_marker_count",
            pa.int64(),
            nullable=False,
            metadata={
                "comment": "Number of marker genes used to estimate genome quality. Data from CheckM.",
                "jsonschema_type": "integer",
            },
        ),
        pa.field(
            "checkm_marker_lineage",
            pa.string(),
            nullable=False,
            metadata={
                "comment": "Lineage of marker genes used to estimate genome quality. Data from CheckM.",
                "jsonschema_type": "string",
            },
        ),
        pa.field(
            "checkm_marker_set_count",
            pa.int64(),
            nullable=False,
            metadata={
                "comment": "Number of marker sets used to estimate genome quality. Data from CheckM.",
                "jsonschema_type": "integer",
            },
        ),
        pa.field(
            "checkm_strain_heterogeneity",
            pa.float64(),
            nullable=False,
            metadata={
                "comment": "Estimated strain heterogeneity of genome. Data from CheckM.",
                "jsonschema_type": "number",
            },
        ),
        pa.field(
            "coding_bases",
            pa.int64(),
            nullable=False,
            metadata={"comment": "Number of coding bases. Data from CheckM.", "jsonschema_type": "integer"},
        ),
        pa.field(
            "coding_density",
            pa.float64(),
            nullable=False,
            metadata={"comment": "Coding density of genome. Data from CheckM.", "jsonschema_type": "number"},
        ),
        pa.field(
            "contig_count",
            pa.int64(),
            nullable=False,
            metadata={"comment": "Number of contigs. Data from CheckM.", "jsonschema_type": "integer"},
        ),
        pa.field(
            "gc_count",
            pa.int64(),
            nullable=False,
            metadata={"comment": "Number of GC bases. Data from CheckM.", "jsonschema_type": "integer"},
        ),
        pa.field(
            "gc_percentage",
            pa.float64(),
            nullable=False,
            metadata={"comment": "GC-content of genome. Data from CheckM.", "jsonschema_type": "number"},
        ),
        pa.field(
            "genome_size",
            pa.int64(),
            nullable=False,
            metadata={"comment": "Size of genome. Data from CheckM.", "jsonschema_type": "integer"},
        ),
        pa.field(
            "gtdb_genome_representative",
            pa.string(),
            nullable=False,
            metadata={
                "comment": "Indicates the representative genome of the GTDB species cluster to which this genome is assigned. Data from GTDB.",
                "jsonschema_type": "string",
            },
        ),
        pa.field(
            "gtdb_representative",
            pa.string(),
            nullable=False,
            metadata={
                "comment": "Indicates if a genome is the representative of a GTDB species cluster. Data from GTDB.",
                "jsonschema_type": "string",
            },
        ),
        pa.field(
            "gtdb_taxonomy",
            pa.string(),
            nullable=False,
            metadata={"comment": "GTDB taxonomy string. Data from GTDB.", "jsonschema_type": "string"},
        ),
        pa.field(
            "gtdb_type_designation_ncbi_taxa",
            pa.string(),
            nullable=False,
            metadata={
                "comment": "Indicates if genome is assembled from the type strain of a species or subspecies according to its NCBI classification. Data from GTDB.",
                "jsonschema_type": "string",
            },
        ),
        pa.field(
            "gtdb_type_designation_ncbi_taxa_sources",
            pa.string(),
            nullable=False,
            metadata={
                "comment": "Authoritative sources supporting type designation in gtdb_type_designation_ncbi_taxa. Data from GTDB.",
                "jsonschema_type": "string",
            },
        ),
        pa.field(
            "gtdb_type_species_of_genus",
            pa.string(),
            nullable=False,
            metadata={
                "comment": "Indicates if genome is assembled from the type species of the genus. Data from GTDB.",
                "jsonschema_type": "string",
            },
        ),
        pa.field(
            "l50_contigs",
            pa.int64(),
            nullable=False,
            metadata={"comment": "L50 of contigs. Data from CheckM.", "jsonschema_type": "integer"},
        ),
        pa.field(
            "l50_scaffolds",
            pa.int64(),
            nullable=False,
            metadata={"comment": "L50 of scaffolds. Data from CheckM.", "jsonschema_type": "integer"},
        ),
        pa.field(
            "longest_contig",
            pa.int64(),
            nullable=False,
            metadata={"comment": "Longest contig. Data from CheckM.", "jsonschema_type": "integer"},
        ),
        pa.field(
            "longest_scaffold",
            pa.int64(),
            nullable=False,
            metadata={"comment": "Longest scaffold. Data from CheckM.", "jsonschema_type": "integer"},
        ),
        pa.field(
            "lsu_23s_contig_len",
            pa.string(),
            nullable=False,
            metadata={
                "comment": "Length of contig containing selected 23S rRNA gene. Data from GTDB.",
                "jsonschema_type": "string",
            },
        ),
        pa.field(
            "lsu_23s_count",
            pa.string(),
            nullable=False,
            metadata={
                "comment": "Number of 23S rRNA genes. Data from HMMER w/ Barrnap HMMs.",
                "jsonschema_type": "string",
            },
        ),
        pa.field(
            "lsu_23s_length",
            pa.string(),
            nullable=False,
            metadata={
                "comment": "Length of single 23S rRNA gene selected from genome. Data from GTDB.",
                "jsonschema_type": "string",
            },
        ),
        pa.field(
            "lsu_23s_query_id",
            pa.string(),
            nullable=False,
            metadata={
                "comment": "Identifier of contig containing selected 23S rRNA gene. Data from GTDB.",
                "jsonschema_type": "string",
            },
        ),
        pa.field(
            "lsu_5s_contig_len",
            pa.string(),
            nullable=False,
            metadata={
                "comment": "Length of contig containing selected 5S rRNA gene. Data from GTDB.",
                "jsonschema_type": "string",
            },
        ),
        pa.field(
            "lsu_5s_count",
            pa.int64(),
            nullable=False,
            metadata={
                "comment": "Number of 5S rRNA genes. Data from HMMER w/ Barrnap HMMs.",
                "jsonschema_type": "integer",
            },
        ),
        pa.field(
            "lsu_5s_length",
            pa.string(),
            nullable=False,
            metadata={
                "comment": "Length of single 5S rRNA gene selected from genome. Data from GTDB.",
                "jsonschema_type": "string",
            },
        ),
        pa.field(
            "lsu_5s_query_id",
            pa.string(),
            nullable=False,
            metadata={
                "comment": "Identifier of contig containing selected 5S rRNA gene. Data from GTDB.",
                "jsonschema_type": "string",
            },
        ),
        pa.field(
            "lsu_silva_23s_blast_align_len",
            pa.string(),
            nullable=False,
            metadata={
                "comment": "Alignment length of top BLAST hit in SILVA LSU database. Data from GTDB.",
                "jsonschema_type": "string",
            },
        ),
        pa.field(
            "lsu_silva_23s_blast_bitscore",
            pa.string(),
            nullable=False,
            metadata={
                "comment": "Bitscore of top BLAST hit in SILVA LSU database. Data from GTDB.",
                "jsonschema_type": "string",
            },
        ),
        pa.field(
            "lsu_silva_23s_blast_evalue",
            pa.string(),
            nullable=False,
            metadata={
                "comment": "E-value of top BLAST hit in SILVA LSU database. Data from GTDB.",
                "jsonschema_type": "string",
            },
        ),
        pa.field(
            "lsu_silva_23s_blast_perc_identity",
            pa.string(),
            nullable=False,
            metadata={
                "comment": "Percent identity of top BLAST hit in SILVA LSU database. Data from GTDB.",
                "jsonschema_type": "string",
            },
        ),
        pa.field(
            "lsu_silva_23s_blast_subject_id",
            pa.string(),
            nullable=False,
            metadata={
                "comment": "Identifier of top BLAST hit in SILVA LSU database. Data from GTDB.",
                "jsonschema_type": "string",
            },
        ),
        pa.field(
            "lsu_silva_23s_taxonomy",
            pa.string(),
            nullable=False,
            metadata={
                "comment": "SILVA taxonomy of top BLAST hit for selected 23S rRNA gene. Data from SILVA.",
                "jsonschema_type": "string",
            },
        ),
        pa.field(
            "mean_contig_length",
            pa.int64(),
            nullable=False,
            metadata={"comment": "Average length of contigs. Data from CheckM.", "jsonschema_type": "integer"},
        ),
        pa.field(
            "mean_scaffold_length",
            pa.int64(),
            nullable=False,
            metadata={"comment": "Average length of scaffolds. Data from CheckM.", "jsonschema_type": "integer"},
        ),
        pa.field(
            "mimag_high_quality",
            pa.string(),
            nullable=False,
            metadata={
                "comment": "Indicates if genome meets the high-quality MIMAG criteria. Data from GTDB.",
                "jsonschema_type": "string",
            },
        ),
        pa.field(
            "mimag_low_quality",
            pa.string(),
            nullable=False,
            metadata={
                "comment": "Indicates if genome meets the low-quality MIMAG criteria. Data from GTDB.",
                "jsonschema_type": "string",
            },
        ),
        pa.field(
            "mimag_medium_quality",
            pa.string(),
            nullable=False,
            metadata={
                "comment": "Indicates if genome meets the medium-quality MIMAG criteria. Data from GTDB.",
                "jsonschema_type": "string",
            },
        ),
        pa.field(
            "n50_contigs",
            pa.int64(),
            nullable=False,
            metadata={"comment": "N50 of contigs. Data from CheckM.", "jsonschema_type": "integer"},
        ),
        pa.field(
            "n50_scaffolds",
            pa.int64(),
            nullable=False,
            metadata={"comment": "N50 of scaffolds. Data from CheckM.", "jsonschema_type": "integer"},
        ),
        pa.field(
            "ncbi_assembly_level",
            pa.string(),
            nullable=False,
            metadata={"comment": "NCBI assembly level. Data from NCBI.", "jsonschema_type": "string"},
        ),
        pa.field(
            "ncbi_assembly_name",
            pa.string(),
            nullable=False,
            metadata={"comment": "Assembly name. Data from NCBI.", "jsonschema_type": "string"},
        ),
        pa.field(
            "ncbi_assembly_type",
            pa.string(),
            nullable=False,
            metadata={"comment": "NCBI assembly type. Data from NCBI.", "jsonschema_type": "string"},
        ),
        pa.field(
            "ncbi_bioproject",
            pa.string(),
            nullable=False,
            metadata={"comment": "NCBI BioProject for genome. Data from NCBI.", "jsonschema_type": "string"},
        ),
        pa.field(
            "ncbi_biosample",
            pa.string(),
            nullable=False,
            metadata={"comment": "NCBI BioSample for genome. Data from NCBI.", "jsonschema_type": "string"},
        ),
        pa.field(
            "ncbi_contig_count",
            pa.string(),
            nullable=False,
            metadata={"comment": "Number of contigs. Data from NCBI.", "jsonschema_type": "string"},
        ),
        pa.field(
            "ncbi_contig_n50",
            pa.string(),
            nullable=False,
            metadata={"comment": "N50 of contigs. Data from NCBI.", "jsonschema_type": "string"},
        ),
        pa.field(
            "ncbi_country",
            pa.string(),
            nullable=False,
            metadata={"comment": "Country. Data from NCBI.", "jsonschema_type": "string"},
        ),
        pa.field(
            "ncbi_date",
            pa.string(),
            nullable=False,
            metadata={"comment": "Data submitted to NCBI. Data from NCBI.", "jsonschema_type": "string"},
        ),
        pa.field(
            "ncbi_genbank_assembly_accession",
            pa.string(),
            nullable=False,
            metadata={"comment": "GenBank assembly accession.. Data from NCBI.", "jsonschema_type": "string"},
        ),
        pa.field(
            "ncbi_genome_category",
            pa.string(),
            nullable=False,
            metadata={
                "comment": "Genome is assembled from a single cell, metagenome, or environmental sample. Data from NCBI/GTDB.",
                "jsonschema_type": "string",
            },
        ),
        pa.field(
            "ncbi_genome_representation",
            pa.string(),
            nullable=False,
            metadata={
                "comment": "Indicates if genome is full or partial. Data from NCBI.",
                "jsonschema_type": "string",
            },
        ),
        pa.field(
            "ncbi_isolate",
            pa.string(),
            nullable=False,
            metadata={"comment": "Isolate name at NCBI. Data from NCBI.", "jsonschema_type": "string"},
        ),
        pa.field(
            "ncbi_isolation_source",
            pa.string(),
            nullable=False,
            metadata={"comment": "Isolation source. Data from NCBI.", "jsonschema_type": "string"},
        ),
        pa.field(
            "ncbi_lat_lon",
            pa.string(),
            nullable=False,
            metadata={"comment": "Latitude and longitude. Data from NCBI.", "jsonschema_type": "string"},
        ),
        pa.field(
            "ncbi_molecule_count",
            pa.int64(),
            nullable=False,
            metadata={"comment": "Molecule count. Data from NCBI.", "jsonschema_type": "integer"},
        ),
        pa.field(
            "ncbi_ncrna_count",
            pa.string(),
            nullable=False,
            metadata={"comment": "Non-coding RNA count. Data from NCBI.", "jsonschema_type": "string"},
        ),
        pa.field(
            "ncbi_organism_name",
            pa.string(),
            nullable=False,
            metadata={"comment": "Organism name at NCBI. Data from NCBI.", "jsonschema_type": "string"},
        ),
        pa.field(
            "ncbi_protein_count",
            pa.string(),
            nullable=False,
            metadata={"comment": "Protein count. Data from NCBI.", "jsonschema_type": "string"},
        ),
        pa.field(
            "ncbi_refseq_category",
            pa.string(),
            nullable=False,
            metadata={"comment": "NCBI RefSeq genome category. Data from NCBI.", "jsonschema_type": "string"},
        ),
        pa.field(
            "ncbi_rrna_count",
            pa.string(),
            nullable=False,
            metadata={"comment": "rRNA count. Data from NCBI.", "jsonschema_type": "string"},
        ),
        pa.field(
            "ncbi_scaffold_count",
            pa.string(),
            nullable=False,
            metadata={"comment": "Number of scaffolds. Data from NCBI.", "jsonschema_type": "string"},
        ),
        pa.field(
            "ncbi_scaffold_l50",
            pa.string(),
            nullable=False,
            metadata={"comment": "L50 of scaffolds. Data from NCBI.", "jsonschema_type": "string"},
        ),
        pa.field(
            "ncbi_scaffold_n50",
            pa.string(),
            nullable=False,
            metadata={"comment": "N50 of scaffolds. Data from NCBI.", "jsonschema_type": "string"},
        ),
        pa.field(
            "ncbi_scaffold_n75",
            pa.string(),
            nullable=False,
            metadata={"comment": "N75 of scaffolds. Data from NCBI.", "jsonschema_type": "string"},
        ),
        pa.field(
            "ncbi_scaffold_n90",
            pa.string(),
            nullable=False,
            metadata={"comment": "N90 of scaffolds. Data from NCBI.", "jsonschema_type": "string"},
        ),
        pa.field(
            "ncbi_seq_rel_date",
            pa.string(),
            nullable=False,
            metadata={"comment": "NCBI sequence release date. Data from NCBI.", "jsonschema_type": "string"},
        ),
        pa.field(
            "ncbi_spanned_gaps",
            pa.int64(),
            nullable=False,
            metadata={"comment": "Number of spanned gaps. Data from NCBI.", "jsonschema_type": "integer"},
        ),
        pa.field(
            "ncbi_species_taxid",
            pa.int64(),
            nullable=False,
            metadata={"comment": "NCBI species taxonomy identifier. Data from NCBI.", "jsonschema_type": "integer"},
        ),
        pa.field(
            "ncbi_ssu_count",
            pa.string(),
            nullable=False,
            metadata={"comment": "Number of 16S rRNA genes. Data from NCBI.", "jsonschema_type": "string"},
        ),
        pa.field(
            "ncbi_strain_identifiers",
            pa.string(),
            nullable=False,
            metadata={
                "comment": "NCBI strain information from the assembly report. Data from NCBI.",
                "jsonschema_type": "string",
            },
        ),
        pa.field(
            "ncbi_submitter",
            pa.string(),
            nullable=False,
            metadata={"comment": "Submitter at NCBI. Data from NCBI.", "jsonschema_type": "string"},
        ),
        pa.field(
            "ncbi_taxid",
            pa.int64(),
            nullable=False,
            metadata={"comment": "NCBI taxonomy identifier. Data from NCBI.", "jsonschema_type": "integer"},
        ),
        pa.field(
            "ncbi_taxonomy",
            pa.string(),
            nullable=False,
            metadata={"comment": "NCBI taxonomy string. Data from NCBI.", "jsonschema_type": "string"},
        ),
        pa.field(
            "ncbi_taxonomy_unfiltered",
            pa.string(),
            nullable=False,
            metadata={
                "comment": "Full NCBI taxonomy string, including non-standard or unspecified ranks. Data from NCBI.",
                "jsonschema_type": "string",
            },
        ),
        pa.field(
            "ncbi_total_gap_length",
            pa.int64(),
            nullable=False,
            metadata={"comment": "Length of all gaps. Data from NCBI.", "jsonschema_type": "integer"},
        ),
        pa.field(
            "ncbi_total_length",
            pa.int64(),
            nullable=False,
            metadata={"comment": "Size of genome. Data from NCBI.", "jsonschema_type": "integer"},
        ),
        pa.field(
            "ncbi_translation_table",
            pa.string(),
            nullable=False,
            metadata={"comment": "Translation table. Data from NCBI.", "jsonschema_type": "string"},
        ),
        pa.field(
            "ncbi_trna_count",
            pa.string(),
            nullable=False,
            metadata={"comment": "tRNA count. Data from NCBI.", "jsonschema_type": "string"},
        ),
        pa.field(
            "ncbi_type_material_designation",
            pa.string(),
            nullable=False,
            metadata={
                "comment": "Indicates if genome is assembled from type material. Data from NCBI.",
                "jsonschema_type": "string",
            },
        ),
        pa.field(
            "ncbi_ungapped_length",
            pa.int64(),
            nullable=False,
            metadata={"comment": "Number of ungapped bases. Data from NCBI.", "jsonschema_type": "integer"},
        ),
        pa.field(
            "ncbi_unspanned_gaps",
            pa.int64(),
            nullable=False,
            metadata={"comment": "Number of unspanned gaps. Data from NCBI.", "jsonschema_type": "integer"},
        ),
        pa.field(
            "ncbi_wgs_master",
            pa.string(),
            nullable=False,
            metadata={"comment": "NCBI WGS accession. Data from NCBI.", "jsonschema_type": "string"},
        ),
        pa.field(
            "protein_count",
            pa.int64(),
            nullable=False,
            metadata={"comment": "Number of proteins. Data from Prodigal.", "jsonschema_type": "integer"},
        ),
        pa.field(
            "scaffold_count",
            pa.int64(),
            nullable=False,
            metadata={"comment": "Number of scaffolds. Data from CheckM.", "jsonschema_type": "integer"},
        ),
        pa.field(
            "ssu_contig_len",
            pa.string(),
            nullable=False,
            metadata={
                "comment": "Length of contig containing selected 16S rRNA gene. Data from GTDB.",
                "jsonschema_type": "string",
            },
        ),
        pa.field(
            "ssu_count",
            pa.int64(),
            nullable=False,
            metadata={
                "comment": "Number of 16S rRNA genes. Data from HMMER w/ Barrnap HMMs.",
                "jsonschema_type": "integer",
            },
        ),
        pa.field(
            "ssu_gg_blast_align_len",
            pa.string(),
            nullable=False,
            metadata={
                "comment": "Alignment length of top BLAST hit in Greengenes. Data from GTDB.",
                "jsonschema_type": "string",
            },
        ),
        pa.field(
            "ssu_gg_blast_bitscore",
            pa.string(),
            nullable=False,
            metadata={
                "comment": "Bitscore of top BLAST hit in Greengenes. Data from GTDB.",
                "jsonschema_type": "string",
            },
        ),
        pa.field(
            "ssu_gg_blast_evalue",
            pa.string(),
            nullable=False,
            metadata={
                "comment": "E-value of top BLAST hit in Greengenes. Data from GTDB.",
                "jsonschema_type": "string",
            },
        ),
        pa.field(
            "ssu_gg_blast_perc_identity",
            pa.string(),
            nullable=False,
            metadata={
                "comment": "Percent identity of top BLAST hit in Greengenes. Data from GTDB.",
                "jsonschema_type": "string",
            },
        ),
        pa.field(
            "ssu_gg_blast_subject_id",
            pa.string(),
            nullable=False,
            metadata={
                "comment": "Identifier of top BLAST hit in Greengenes. Data from GTDB.",
                "jsonschema_type": "string",
            },
        ),
        pa.field(
            "ssu_gg_taxonomy",
            pa.string(),
            nullable=False,
            metadata={"comment": "Greengenes taxonomy. Data from Greengenes.", "jsonschema_type": "string"},
        ),
        pa.field(
            "ssu_length",
            pa.string(),
            nullable=False,
            metadata={
                "comment": "Length of single 16S rRNA gene selected from genome. Data from GTDB.",
                "jsonschema_type": "string",
            },
        ),
        pa.field(
            "ssu_query_id",
            pa.string(),
            nullable=False,
            metadata={
                "comment": "Identifier of contig containing selected 16S rRNA gene. Data from GTDB.",
                "jsonschema_type": "string",
            },
        ),
        pa.field(
            "ssu_silva_blast_align_len",
            pa.string(),
            nullable=False,
            metadata={
                "comment": "Alignment length of top BLAST hit in SILVA SSU database. Data from GTDB.",
                "jsonschema_type": "string",
            },
        ),
        pa.field(
            "ssu_silva_blast_bitscore",
            pa.string(),
            nullable=False,
            metadata={
                "comment": "Bitscore of top BLAST hit in SILVA SSU database. Data from GTDB.",
                "jsonschema_type": "string",
            },
        ),
        pa.field(
            "ssu_silva_blast_evalue",
            pa.string(),
            nullable=False,
            metadata={
                "comment": "E-value of top BLAST hit in SILVA SSU database. Data from GTDB.",
                "jsonschema_type": "string",
            },
        ),
        pa.field(
            "ssu_silva_blast_perc_identity",
            pa.string(),
            nullable=False,
            metadata={
                "comment": "Percent identity of top BLAST hit in SILVA SSU database. Data from GTDB.",
                "jsonschema_type": "string",
            },
        ),
        pa.field(
            "ssu_silva_blast_subject_id",
            pa.string(),
            nullable=False,
            metadata={
                "comment": "Identifier of top BLAST hit in SILVA SSU database. Data from GTDB.",
                "jsonschema_type": "string",
            },
        ),
        pa.field(
            "ssu_silva_taxonomy",
            pa.string(),
            nullable=False,
            metadata={
                "comment": "SILVA taxonomy of top BLAST hit for selected 16S rRNA gene. Data from SILVA.",
                "jsonschema_type": "string",
            },
        ),
        pa.field(
            "total_gap_length",
            pa.int64(),
            nullable=False,
            metadata={"comment": "Length of all gaps. Data from CheckM.", "jsonschema_type": "integer"},
        ),
        pa.field(
            "trna_aa_count",
            pa.int64(),
            nullable=False,
            metadata={
                "comment": "Number of standard amino acids with a tRNA. Data from tRNAscan-SE.",
                "jsonschema_type": "integer",
            },
        ),
        pa.field(
            "trna_count",
            pa.int64(),
            nullable=False,
            metadata={
                "comment": "Total number of identified tRNAs. Data from tRNAscan-SE.",
                "jsonschema_type": "integer",
            },
        ),
        pa.field(
            "trna_selenocysteine_count",
            pa.int64(),
            nullable=False,
            metadata={
                "comment": "Number of tRNAs for selenocysteine. Data from tRNAscan-SE.",
                "jsonschema_type": "integer",
            },
        ),
    ]
)

GTDB_TAXONOMY_STRUCT: Final[pa.StructType] = pa.struct(
    [
        pa.field(
            "ncbi_id",
            pa.string(),
            nullable=False,
            metadata={"comment": "ncbi_id column from ar53_taxonomy.tsv", "jsonschema_type": "string"},
        ),
        pa.field(
            "gtdb_id",
            pa.string(),
            nullable=False,
            metadata={"comment": "gtdb_id column from ar53_taxonomy.tsv", "jsonschema_type": "string"},
        ),
    ]
)

GTDB_VS_NCBI_STRUCT: Final[pa.StructType] = pa.struct(
    [
        pa.field(
            "gtdb_taxon",
            pa.string(),
            nullable=False,
            metadata={
                "comment": "GTDB taxon name with rank prefix (e.g. p__Thermoplasmatota).",
                "jsonschema_type": "string",
            },
        ),
        pa.field(
            "n_genomes",
            pa.int64(),
            nullable=False,
            metadata={"comment": "Number of genomes assigned to the taxon.", "jsonschema_type": "integer"},
        ),
        pa.field(
            "n_ncbi_taxa",
            pa.int64(),
            nullable=False,
            metadata={"comment": "Number of corresponding NCBI taxa at the same rank.", "jsonschema_type": "integer"},
        ),
        pa.field(
            "ncbi_taxon_list",
            pa.string(),
            nullable=False,
            metadata={
                "comment": "Comma-separated list of corresponding NCBI taxa and genome percentages.",
                "jsonschema_type": "string",
            },
        ),
        pa.field(
            "rank",
            pa.string(),
            nullable=False,
            metadata={"comment": "Taxonomic rank of the spreadsheet page.", "jsonschema_type": "string"},
        ),
        pa.field(
            "release",
            pa.string(),
            nullable=False,
            metadata={"comment": "GTDB release version string (e.g. 232.0).", "jsonschema_type": "string"},
        ),
        pa.field(
            "kingdom",
            pa.string(),
            nullable=False,
            metadata={"comment": "Taxonomic kingdom (domain) from the source workbook.", "jsonschema_type": "string"},
        ),
    ]
)

NCBI_VS_GTDB_STRUCT: Final[pa.StructType] = pa.struct(
    [
        pa.field(
            "ncbi_taxon",
            pa.string(),
            nullable=False,
            metadata={
                "comment": "NCBI taxon name with rank prefix (e.g. s__Escherichia coli).",
                "jsonschema_type": "string",
            },
        ),
        pa.field(
            "n_genomes",
            pa.int64(),
            nullable=False,
            metadata={"comment": "Number of genomes assigned to the taxon.", "jsonschema_type": "integer"},
        ),
        pa.field(
            "n_gtdb_taxa",
            pa.int64(),
            nullable=False,
            metadata={"comment": "Number of corresponding GTDB taxa at the same rank.", "jsonschema_type": "integer"},
        ),
        pa.field(
            "gtdb_taxon_list",
            pa.string(),
            nullable=False,
            metadata={
                "comment": "Comma-separated list of corresponding GTDB taxa and genome percentages.",
                "jsonschema_type": "string",
            },
        ),
        pa.field(
            "rank",
            pa.string(),
            nullable=False,
            metadata={"comment": "Taxonomic rank of the spreadsheet page.", "jsonschema_type": "string"},
        ),
        pa.field(
            "release",
            pa.string(),
            nullable=False,
            metadata={"comment": "GTDB release version string (e.g. 232.0).", "jsonschema_type": "string"},
        ),
        pa.field(
            "kingdom",
            pa.string(),
            nullable=False,
            metadata={"comment": "Taxonomic kingdom (domain) from the source workbook.", "jsonschema_type": "string"},
        ),
    ]
)

GTDB_METADATA_SCHEMA: Final[pa.Schema] = assemble_pyarrow_schema(GTDB_METADATA_STRUCT)
GTDB_TAXONOMY_SCHEMA: Final[pa.Schema] = assemble_pyarrow_schema(GTDB_TAXONOMY_STRUCT)
GTDB_VS_NCBI_SCHEMA: Final[pa.Schema] = assemble_pyarrow_schema(GTDB_VS_NCBI_STRUCT)
NCBI_VS_GTDB_SCHEMA: Final[pa.Schema] = assemble_pyarrow_schema(NCBI_VS_GTDB_STRUCT)
SCHEMAS: Final[dict[str, pa.Schema]] = {
    GTDB_METADATA_TABLE: GTDB_METADATA_SCHEMA,
    GTDB_TAXONOMY_TABLE: GTDB_TAXONOMY_SCHEMA,
    GTDB_VS_NCBI_TABLE: GTDB_VS_NCBI_SCHEMA,
    NCBI_VS_GTDB_TABLE: NCBI_VS_GTDB_SCHEMA,
}
