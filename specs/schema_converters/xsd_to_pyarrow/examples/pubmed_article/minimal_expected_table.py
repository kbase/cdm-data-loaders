"""Expected PyArrow table for pubmed_article minimal.xml (xml_tag='PubmedArticle')."""

from typing import Final

import pyarrow as pa
from expected_schema import EXPECTED_SCHEMA

EXPECTED_TABLE: Final = pa.Table.from_pylist(
    [
        {
            "MedlineCitation": {
                "_Status": "MEDLINE",
                "PMID": {"_Version": "1", "__text": "38123456"},
                "Article": {
                    "_PubModel": "Print-Electronic",
                    "Journal": {
                        "JournalIssue": {"_CitedMedium": "Internet", "PubDate": {"MedlineDate": "Sample_MedlineDate_1"}}
                    },
                    "ArticleTitle": {
                        "__text": "Structural basis of <i>TP53</i> tetramerization and Ca<sup>2+</sup> signaling"
                    },
                    "ELocationID": [{"_EIdType": "doi", "__text": "10.1038/s41586-024-07123-x"}],
                    "Language": ["eng"],
                    "PublicationTypeList": {"PublicationType": [{"_UI": "D016428", "__text": "Journal Article"}]},
                },
                "MedlineJournalInfo": {"MedlineTA": "Nature"},
            }
        },
    ],
    schema=EXPECTED_SCHEMA,
)
