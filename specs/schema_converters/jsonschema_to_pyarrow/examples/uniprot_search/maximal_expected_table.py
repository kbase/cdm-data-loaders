"""Expected PyArrow table for maximal real-world example uniprot_search."""

import datetime as dt
from typing import Final

import pyarrow as pa
from expected_schema import EXPECTED_SCHEMA

EXPECTED_TABLE: Final = pa.Table.from_pylist(
    [
        {
            "results": [
                {
                    "entryAudit": {
                        "sequenceVersion": 1,
                        "firstPublicDate": dt.date(2014, 6, 11),
                        "lastAnnotationUpdateDate": dt.date(2026, 9, 2),
                        "lastSequenceUpdateDate": dt.date(2014, 6, 11),
                        "entryVersion": 59,
                    },
                    "entryType": "UniProtKB unreviewed (TrEMBL)",
                    "annotationScore": 4.0,
                    "proteinDescription": {
                        "alternativeNames": [
                            {
                                "fullName": {
                                    "value": "Large structural protein",
                                    "evidences": [
                                        {"evidenceCode": "ECO:0000256", "id": "PIRNR000830", "source": "PIRNR"}
                                    ],
                                }
                            },
                            {
                                "fullName": {
                                    "value": "Replicase",
                                    "evidences": [
                                        {"evidenceCode": "ECO:0000256", "id": "PIRNR000830", "source": "PIRNR"}
                                    ],
                                }
                            },
                            {
                                "fullName": {
                                    "value": "Transcriptase",
                                    "evidences": [
                                        {"evidenceCode": "ECO:0000256", "id": "PIRNR000830", "source": "PIRNR"}
                                    ],
                                }
                            },
                        ],
                        "recommendedName": {
                            "shortNames": [
                                {
                                    "value": "Protein L",
                                    "evidences": [
                                        {"evidenceCode": "ECO:0000256", "id": "PIRNR000830", "source": "PIRNR"}
                                    ],
                                }
                            ],
                            "fullName": {
                                "value": "RNA-directed RNA polymerase L",
                                "evidences": [{"evidenceCode": "ECO:0000256", "id": "PIRNR000830", "source": "PIRNR"}],
                            },
                        },
                        "includes": [
                            {
                                "recommendedName": {
                                    "ecNumbers": [
                                        {
                                            "value": "2.7.7.48",
                                            "evidences": [
                                                {"evidenceCode": "ECO:0000256", "id": "PIRNR000830", "source": "PIRNR"}
                                            ],
                                        }
                                    ],
                                    "fullName": {
                                        "value": "RNA-directed RNA polymerase",
                                        "evidences": [
                                            {"evidenceCode": "ECO:0000256", "id": "PIRNR000830", "source": "PIRNR"}
                                        ],
                                    },
                                }
                            },
                            {
                                "recommendedName": {
                                    "ecNumbers": [
                                        {
                                            "value": "3.6.1.-",
                                            "evidences": [
                                                {"evidenceCode": "ECO:0000256", "id": "PIRNR000830", "source": "PIRNR"}
                                            ],
                                        }
                                    ],
                                    "fullName": {
                                        "value": "GTP phosphohydrolase",
                                        "evidences": [
                                            {"evidenceCode": "ECO:0000256", "id": "PIRNR000830", "source": "PIRNR"}
                                        ],
                                    },
                                }
                            },
                            {
                                "alternativeNames": [
                                    {
                                        "fullName": {
                                            "value": "PRNTase",
                                            "evidences": [
                                                {"evidenceCode": "ECO:0000256", "id": "PIRNR000830", "source": "PIRNR"}
                                            ],
                                        }
                                    }
                                ],
                                "recommendedName": {
                                    "ecNumbers": [
                                        {
                                            "value": "2.7.7.88",
                                            "evidences": [
                                                {"evidenceCode": "ECO:0000256", "id": "PIRNR000830", "source": "PIRNR"}
                                            ],
                                        }
                                    ],
                                    "fullName": {
                                        "value": "GDP polyribonucleotidyltransferase",
                                        "evidences": [
                                            {"evidenceCode": "ECO:0000256", "id": "PIRNR000830", "source": "PIRNR"}
                                        ],
                                    },
                                },
                            },
                            {
                                "recommendedName": {
                                    "shortNames": [
                                        {
                                            "value": "N1-2'-O-MTase",
                                            "evidences": [
                                                {"evidenceCode": "ECO:0000256", "id": "PIRNR000830", "source": "PIRNR"}
                                            ],
                                        }
                                    ],
                                    "fullName": {
                                        "value": "mRNA (nucleoside-2'-O-)-methyltransferase",
                                        "evidences": [
                                            {"evidenceCode": "ECO:0000256", "id": "PIRNR000830", "source": "PIRNR"}
                                        ],
                                    },
                                }
                            },
                            {
                                "recommendedName": {
                                    "shortNames": [
                                        {
                                            "value": "G-N7-MTase",
                                            "evidences": [
                                                {"evidenceCode": "ECO:0000256", "id": "PIRNR000830", "source": "PIRNR"}
                                            ],
                                        }
                                    ],
                                    "fullName": {
                                        "value": "mRNA (guanine-N(7)-)-methyltransferase",
                                        "evidences": [
                                            {"evidenceCode": "ECO:0000256", "id": "PIRNR000830", "source": "PIRNR"}
                                        ],
                                    },
                                }
                            },
                        ],
                    },
                    "uniProtKBCrossReferences": [
                        {
                            "database": "EMBL",
                            "properties": [
                                {"key": "ProteinId", "value": "BAO58314.1"},
                                {"key": "Status", "value": "-"},
                                {"key": "MoleculeType", "value": "Viral_cRNA"},
                            ],
                            "id": "AB910309",
                        },
                        {
                            "database": "GO",
                            "properties": [
                                {"key": "GoTerm", "value": "C:host cell cytoplasm"},
                                {"key": "GoEvidenceType", "value": "IEA:UniProtKB-SubCell"},
                            ],
                            "id": "GO:0030430",
                        },
                    ],
                    "genes": [
                        {
                            "geneName": {
                                "value": "L",
                                "evidences": [{"evidenceCode": "ECO:0000313", "id": "BAO58314.1", "source": "EMBL"}],
                            }
                        }
                    ],
                    "comments": [
                        {
                            "commentType": "CATALYTIC ACTIVITY",
                            "reaction": {
                                "reactionCrossReferences": [
                                    {"database": "Rhea", "id": "RHEA:21248"},
                                    {"database": "Rhea", "id": "RHEA-COMP:14527"},
                                    {"database": "Rhea", "id": "RHEA-COMP:17342"},
                                    {"database": "ChEBI", "id": "CHEBI:33019"},
                                    {"database": "ChEBI", "id": "CHEBI:61557"},
                                    {"database": "ChEBI", "id": "CHEBI:140395"},
                                ],
                                "ecNumber": "2.7.7.48",
                                "name": "RNA(n) + a ribonucleoside 5'-triphosphate = RNA(n+1) + diphosphate",
                                "evidences": [
                                    {"evidenceCode": "ECO:0000256", "id": "PIRNR000830", "source": "PIRNR"},
                                    {"evidenceCode": "ECO:0000256", "id": "PRU00539", "source": "PROSITE-ProRule"},
                                ],
                            },
                        },
                        {
                            "commentType": "SUBCELLULAR LOCATION",
                            "subcellularLocations": [
                                {
                                    "location": {
                                        "id": "SL-0274",
                                        "value": "Virion",
                                        "evidences": [
                                            {"evidenceCode": "ECO:0000256", "id": "PIRNR000830", "source": "PIRNR"}
                                        ],
                                    }
                                },
                                {
                                    "location": {
                                        "id": "SL-0381",
                                        "value": "Host cytoplasm",
                                        "evidences": [
                                            {"evidenceCode": "ECO:0000256", "id": "PIRNR000830", "source": "PIRNR"}
                                        ],
                                    }
                                },
                            ],
                        },
                        {
                            "commentType": "FUNCTION",
                            "texts": [
                                {
                                    "value": "RNA-directed RNA polymerase that catalyzes the replication of viral genomic RNA. The template is composed of the viral RNA tightly encapsidated by the nucleoprotein (N). The replicase mode is dependent on intracellular N protein concentration. In this mode, the polymerase replicates the whole viral genome without recognizing transcriptional signals, and the replicated genome is not caped or polyadenylated",
                                    "evidences": [
                                        {"evidenceCode": "ECO:0000256", "id": "ARBA00003132", "source": "ARBA"},
                                        {"evidenceCode": "ECO:0000256", "id": "PIRNR000830", "source": "PIRNR"},
                                    ],
                                }
                            ],
                        },
                    ],
                    "keywords": [
                        {
                            "category": "Ligand",
                            "name": "ATP-binding",
                            "id": "KW-0067",
                            "evidences": [
                                {"evidenceCode": "ECO:0000256", "id": "ARBA00022840", "source": "ARBA"},
                                {"evidenceCode": "ECO:0000256", "id": "PIRNR000830", "source": "PIRNR"},
                            ],
                        },
                        {
                            "category": "Cellular component",
                            "name": "Host cytoplasm",
                            "id": "KW-1035",
                            "evidences": [
                                {"evidenceCode": "ECO:0000256", "id": "ARBA00023200", "source": "ARBA"},
                                {"evidenceCode": "ECO:0000256", "id": "PIRNR000830", "source": "PIRNR"},
                            ],
                        },
                        {
                            "category": "Molecular function",
                            "name": "Hydrolase",
                            "id": "KW-0378",
                            "evidences": [{"evidenceCode": "ECO:0000256", "id": "ARBA00022801", "source": "ARBA"}],
                        },
                        {
                            "category": "Ligand",
                            "name": "Magnesium",
                            "id": "KW-0460",
                            "evidences": [{"evidenceCode": "ECO:0000256", "id": "ARBA00022842", "source": "ARBA"}],
                        },
                        {
                            "category": "Ligand",
                            "name": "Metal-binding",
                            "id": "KW-0479",
                            "evidences": [{"evidenceCode": "ECO:0000256", "id": "ARBA00022723", "source": "ARBA"}],
                        },
                        {
                            "category": "Molecular function",
                            "name": "Methyltransferase",
                            "id": "KW-0489",
                            "evidences": [
                                {"evidenceCode": "ECO:0000256", "id": "ARBA00022603", "source": "ARBA"},
                                {"evidenceCode": "ECO:0000256", "id": "PIRNR000830", "source": "PIRNR"},
                            ],
                        },
                        {
                            "category": "Biological process",
                            "name": "mRNA capping",
                            "id": "KW-0506",
                            "evidences": [
                                {"evidenceCode": "ECO:0000256", "id": "ARBA00023042", "source": "ARBA"},
                                {"evidenceCode": "ECO:0000256", "id": "PIRNR000830", "source": "PIRNR"},
                            ],
                        },
                        {
                            "category": "Biological process",
                            "name": "mRNA processing",
                            "id": "KW-0507",
                            "evidences": [
                                {"evidenceCode": "ECO:0000256", "id": "ARBA00022664", "source": "ARBA"},
                                {"evidenceCode": "ECO:0000256", "id": "PIRNR000830", "source": "PIRNR"},
                            ],
                        },
                        {
                            "category": "Molecular function",
                            "name": "Multifunctional enzyme",
                            "id": "KW-0511",
                            "evidences": [{"evidenceCode": "ECO:0000256", "id": "ARBA00023268", "source": "ARBA"}],
                        },
                        {
                            "category": "Ligand",
                            "name": "Nucleotide-binding",
                            "id": "KW-0547",
                            "evidences": [
                                {"evidenceCode": "ECO:0000256", "id": "ARBA00022741", "source": "ARBA"},
                                {"evidenceCode": "ECO:0000256", "id": "PIRNR000830", "source": "PIRNR"},
                            ],
                        },
                        {
                            "category": "Molecular function",
                            "name": "Nucleotidyltransferase",
                            "id": "KW-0548",
                            "evidences": [
                                {"evidenceCode": "ECO:0000256", "id": "ARBA00022695", "source": "ARBA"},
                                {"evidenceCode": "ECO:0000256", "id": "PIRNR000830", "source": "PIRNR"},
                            ],
                        },
                        {
                            "category": "Molecular function",
                            "name": "RNA-directed RNA polymerase",
                            "id": "KW-0696",
                            "evidences": [
                                {"evidenceCode": "ECO:0000256", "id": "ARBA00022484", "source": "ARBA"},
                                {"evidenceCode": "ECO:0000256", "id": "PIRNR000830", "source": "PIRNR"},
                            ],
                        },
                        {
                            "category": "Ligand",
                            "name": "S-adenosyl-L-methionine",
                            "id": "KW-0949",
                            "evidences": [
                                {"evidenceCode": "ECO:0000256", "id": "ARBA00022691", "source": "ARBA"},
                                {"evidenceCode": "ECO:0000256", "id": "PIRNR000830", "source": "PIRNR"},
                            ],
                        },
                        {
                            "category": "Molecular function",
                            "name": "Transferase",
                            "id": "KW-0808",
                            "evidences": [
                                {"evidenceCode": "ECO:0000256", "id": "ARBA00022679", "source": "ARBA"},
                                {"evidenceCode": "ECO:0000256", "id": "PIRNR000830", "source": "PIRNR"},
                            ],
                        },
                        {
                            "category": "Biological process",
                            "name": "Viral RNA replication",
                            "id": "KW-0693",
                            "evidences": [
                                {"evidenceCode": "ECO:0000256", "id": "ARBA00022953", "source": "ARBA"},
                                {"evidenceCode": "ECO:0000256", "id": "PIRNR000830", "source": "PIRNR"},
                            ],
                        },
                        {
                            "category": "Cellular component",
                            "name": "Virion",
                            "id": "KW-0946",
                            "evidences": [
                                {"evidenceCode": "ECO:0000256", "id": "ARBA00022844", "source": "ARBA"},
                                {"evidenceCode": "ECO:0000256", "id": "PIRNR000830", "source": "PIRNR"},
                            ],
                        },
                        {
                            "category": "Ligand",
                            "name": "Zinc",
                            "id": "KW-0862",
                            "evidences": [{"evidenceCode": "ECO:0000256", "id": "ARBA00022833", "source": "ARBA"}],
                        },
                    ],
                    "sequence": {
                        "value": "MEQSDYQDILYPEVHLNSPIVISKLVGILEYAQVIHNQLLTDHTIIKNIQFRLRNGFNSPRIQTLSTMGEIINKIKNKYSNYFHIPYPECNQKLFRIVDPELTSKLESLLNKGDTLYLKIRSDIIKCFDKLKMKMNISNDLLNDNSQLILDLPLIIKGSQWFFPFLFWFSIKTETRNCIRQNQKARVRSQYRPHLSETKRITLVVTSDLITIFDHINKCIFYLTFEMLLMYCDVIEGRLMTETAMSLDCRFTNLLPRVQYMWDLLDGMFESLGNQIYSVIALLEPLSLAYLQLIDADPQIRGTFLHHCFSELEEIIFDKSPFDPFVYENLINGLDYIYLTDDIHLTAEVFSFFRSFGHPYLEAQNAANNVRKYMNQPKVISYQTLMQGHAIFCGIIINGFRDRHGGTWPPVELPSHASAVIRNAQLSGEGLTSEQCAQHWRSFCGFKFKCFMPLSLDSDLTMYLRDKALSPVRSEWDSVYAKEYLRYNPGLPTSSRRLVNVFLEDDKFDPYEMIMYVINGDYLIDDEFNLSYSLKEKEIKEVGRLFAKMTYKMRACQVIAENLIANGVGKFFKDNGMAKDEHKLTKTLHKLAISGVPKDNSQLYLDECWEQAVRHCSSDTHTKKQTMGSQSKRIIESKSSRSPLNNRDTLKGKRDPNTQLKYPSNTEYYETISSFITTDLKKYCLNWRYESSSVFAERLNEIYGLPGFFQWLHKILEKSVLYVSDPSSPPDFDQHIDIESVPNDHIFIKYPMGGIEGFCQKLWTISTIPFLYLAAFDTGVRIASLVQGDNQAIAVTKRVPSSWSYSKKKEESTKITTQYFLNLRQRLHDIGHELKANETIISSHFFVYSKGIYYDGILLSQALKSMARCVFWSETIVDETRSACSNISTTLAKAIERGYDKFVAYAINIYKTIHQVLIALSFTINPTMTPDITEPFYKSLDLLKNLVLIPAPLGGMNYMNMSRLFVRNIGDPITASFADIKRMIECGLLGCSILSQIMYQKCGSSKYLDWASDPYSINLPYSQSMTKVLKNVTARYVLMHSPNPMLKDLFHEKSQEEDEILAEFLLDRHLIIPRAAHEILSNSVTGARESIAGMLDTTKGLIRASMSRGGLTSSLVLKLSTYDYQQFRTCLEWLYAPTTGIAVSVDSCSVFLAKTIRKRMWVHLTKGREIYGLEVPDILECMQNNIIIDHEDCYSCIQGSRYYTWFFVPSNCQLDQINKSTNSLRVPYVGSTTEERSDMRLSYVRSPSRPLKAAVRIAAVYTWAYGDDDLSWHEAWYLARTRANITFDELKLITPIATSTNLAHRLRDRSTQVKYSGTSLVRVARYTTISNDNMSFIINNKKVDTNFVYQQGMLLGLSILEYIFRYCTSTGQSNTVIHLHADINCCIVQMTDQPYTPSLTKKLPDIKPINNKLIYDPAPIIDTDAARLYSQKYLSHLIDFPSWSTTQLNTVLAKVVAVSIVELITKASKDHLNEIIAVVGDDDINSFITEFLLVDPRLFTLYLGQYTSLQWAYEVHYHRPVGKYQMAEVLHNLLSRASRGIFSVLTNAFSHPRVYRRFWECGLLEPIYGPYIGSQNLHTAVIDYIYNAYITYLDAYLSDQVDDTDIIICETEETCLANRIDNYQSRHLAVLIDMYCDSTRCPNIKGSDTIMRNSILRSFIDNERRTNPLGLTWNLDPLLVDHFSCSITYLRRGIIKQMRLRFDPNISLELAKMIKPDVIYQAPKVPSSWALIDINPEVNDLNTIFGELNSKWKDIPIGQIKIQNYEIHAYRRVGVNSTACYKALEILSVLNRFMSNPLGALFLGEGAGSMLVTYRAFIPFKTIYYNSGISVQHVQGQRELSLYPSEVALVDNKNRLANDPNIKVLFNGKPESTWVGNIDCFAYILSHIETSSLTLIHSDIESSLSKTKNKILEELCHILSMALILGKLGSVLVIKLLPRVGDYTYSFCKYASEFYQQNFLILPRFSNMSSSEIYYIGVHLNTNRLIDPDRIVQYIIRNLQPTPVTFLSYIFETKYRNNMVTNYGLCLSDGHKSDYLSSITKIENVLLSCGLELNGPKIIQQLSGHDYANGETSLESSIMILVREYLNATIQGRETLGLFSPYPVLHESQLREINKCIALKYVVYLLFYLNSISSSKQIMSNLRKGILMYDLRDEFFISRLSANYKKKVMLQEVKTTWIFNIDTPTRKALYKLVGYSLIINHI",
                        "length": 2202,
                        "molWeight": 252830,
                        "crc64": "0B4B3846D2B0EF16",
                        "md5": "E98D71C0EAA4317745F8AEA2695302FD",
                    },
                    "organism": {
                        "taxonId": 1170234,
                        "scientificName": "Feline morbillivirus",
                        "evidences": [{"evidenceCode": "ECO:0000313", "id": "BAO58314.1", "source": "EMBL"}],
                        "lineage": [
                            "Viruses",
                            "Riboviria",
                            "Orthornavirae",
                            "Negarnaviricota",
                            "Haploviricotina",
                            "Monjiviricetes",
                            "Mononegavirales",
                            "Paramyxoviridae",
                            "Orthoparamyxovirinae",
                            "Morbillivirus",
                            "Morbillivirus felis",
                        ],
                    },
                    "proteinExistence": "3: Inferred from homology",
                    "uniProtkbId": "X5I2V6_9PARA",
                    "primaryAccession": "X5I2V6",
                    "references": [
                        {
                            "referenceComments": [
                                {
                                    "type": "STRAIN",
                                    "value": "SS1",
                                    "evidences": [
                                        {"evidenceCode": "ECO:0000313", "id": "BAO58314.1", "source": "EMBL"}
                                    ],
                                }
                            ],
                            "referenceNumber": 1,
                            "referencePositions": ["NUCLEOTIDE SEQUENCE [LARGE SCALE GENOMIC DNA]"],
                            "citation": {
                                "firstPage": "1464",
                                "lastPage": "1468",
                                "volume": "95",
                                "citationCrossReferences": [
                                    {"database": "PubMed", "id": "24728711"},
                                    {"database": "DOI", "id": "10.1099/vir.0.065029-0"},
                                ],
                                "authors": [
                                    "Sakaguchi S.",
                                    "Nakagawa S.",
                                    "Yoshikawa R.",
                                    "Kuwahara C.",
                                    "Hagiwara H.",
                                    "Asai K.",
                                    "Kawakami K.",
                                    "Yamamoto Y.",
                                    "Ogawa M.",
                                    "Miyazawa T.",
                                ],
                                "publicationDate": "2014",
                                "title": "Genetic diversity of feline morbilliviruses isolated in Japan.",
                                "id": "24728711",
                                "journal": "J. Gen. Virol.",
                                "citationType": "journal article",
                            },
                            "evidences": [{"evidenceCode": "ECO:0000313", "id": "BAO58314.1", "source": "EMBL"}],
                        }
                    ],
                    "features": [
                        {
                            "location": {
                                "start": {"value": 672, "modifier": "EXACT"},
                                "end": {"value": 856, "modifier": "EXACT"},
                            },
                            "type": "Domain",
                            "description": "RdRp catalytic",
                            "evidences": [{"evidenceCode": "ECO:0000259", "id": "PS50526", "source": "PROSITE"}],
                        },
                        {
                            "location": {
                                "start": {"value": 1771, "modifier": "EXACT"},
                                "end": {"value": 1976, "modifier": "EXACT"},
                            },
                            "type": "Domain",
                            "description": "Mononegavirus-type SAM-dependent 2'-O-MTase",
                            "evidences": [{"evidenceCode": "ECO:0000259", "id": "PS51590", "source": "PROSITE"}],
                        },
                        {
                            "location": {
                                "start": {"value": 620, "modifier": "EXACT"},
                                "end": {"value": 658, "modifier": "EXACT"},
                            },
                            "type": "Region",
                            "description": "Disordered",
                            "evidences": [{"evidenceCode": "ECO:0000256", "id": "MobiDB-lite", "source": "SAM"}],
                        },
                    ],
                    "extraAttributes": {
                        "countByCommentType": {
                            "FUNCTION": 2,
                            "CATALYTIC ACTIVITY": 5,
                            "SUBCELLULAR LOCATION": 1,
                            "SIMILARITY": 1,
                        },
                        "countByFeatureType": {"Domain": 2, "Region": 1},
                        "uniParcId": "UPI00043ABFDE",
                    },
                },
                {
                    "entryAudit": {
                        "sequenceVersion": 1,
                        "firstPublicDate": dt.date(2014, 6, 11),
                        "lastAnnotationUpdateDate": dt.date(2026, 9, 2),
                        "lastSequenceUpdateDate": dt.date(2014, 6, 11),
                        "entryVersion": 38,
                    },
                    "entryType": "UniProtKB unreviewed (TrEMBL)",
                    "annotationScore": 3.0,
                    "proteinDescription": {
                        "recommendedName": {
                            "ecNumbers": [
                                {
                                    "value": "7.1.1.9",
                                    "evidences": [
                                        {"evidenceCode": "ECO:0000256", "id": "RU000369", "source": "RuleBase"}
                                    ],
                                }
                            ],
                            "fullName": {
                                "value": "Cytochrome c oxidase subunit 1",
                                "evidences": [
                                    {"evidenceCode": "ECO:0000256", "id": "ARBA00015947", "source": "ARBA"},
                                    {"evidenceCode": "ECO:0000256", "id": "RU000369", "source": "RuleBase"},
                                ],
                            },
                        },
                        "flag": "Fragment",
                    },
                    "uniProtKBCrossReferences": [
                        {
                            "database": "EMBL",
                            "properties": [
                                {"key": "ProteinId", "value": "AHN64824.1"},
                                {"key": "Status", "value": "-"},
                                {"key": "MoleculeType", "value": "Genomic_DNA"},
                            ],
                            "id": "KF823081",
                        },
                        {
                            "database": "EMBL",
                            "properties": [
                                {"key": "ProteinId", "value": "AHN64826.1"},
                                {"key": "Status", "value": "-"},
                                {"key": "MoleculeType", "value": "Genomic_DNA"},
                            ],
                            "id": "KF823083",
                        },
                    ],
                    "genes": [
                        {
                            "geneName": {
                                "value": "COX1",
                                "evidences": [{"evidenceCode": "ECO:0000313", "id": "AXB54992.1", "source": "EMBL"}],
                            },
                            "synonyms": [
                                {
                                    "value": "cox1",
                                    "evidences": [
                                        {"evidenceCode": "ECO:0000313", "id": "AKZ31582.1", "source": "EMBL"}
                                    ],
                                }
                            ],
                        }
                    ],
                    "comments": [
                        {
                            "commentType": "SUBCELLULAR LOCATION",
                            "subcellularLocations": [
                                {
                                    "topology": {
                                        "id": "SL-9909",
                                        "value": "Multi-pass membrane protein",
                                        "evidences": [
                                            {"evidenceCode": "ECO:0000256", "id": "RU000369", "source": "RuleBase"}
                                        ],
                                    },
                                    "location": {
                                        "id": "SL-0168",
                                        "value": "Mitochondrion inner membrane",
                                        "evidences": [
                                            {"evidenceCode": "ECO:0000256", "id": "RU000369", "source": "RuleBase"}
                                        ],
                                    },
                                }
                            ],
                        },
                        {
                            "commentType": "CATALYTIC ACTIVITY",
                            "reaction": {
                                "reactionCrossReferences": [
                                    {"database": "Rhea", "id": "RHEA:11436"},
                                    {"database": "Rhea", "id": "RHEA-COMP:10350"},
                                    {"database": "Rhea", "id": "RHEA-COMP:14399"},
                                    {"database": "ChEBI", "id": "CHEBI:15377"},
                                    {"database": "ChEBI", "id": "CHEBI:15378"},
                                    {"database": "ChEBI", "id": "CHEBI:15379"},
                                    {"database": "ChEBI", "id": "CHEBI:29033"},
                                    {"database": "ChEBI", "id": "CHEBI:29034"},
                                ],
                                "ecNumber": "7.1.1.9",
                                "name": "4 Fe(II)-[cytochrome c] + O2 + 8 H(+)(in) = 4 Fe(III)-[cytochrome c] + 2 H2O + 4 H(+)(out)",
                                "evidences": [{"evidenceCode": "ECO:0000256", "id": "RU000369", "source": "RuleBase"}],
                            },
                        },
                        {
                            "commentType": "COFACTOR",
                            "cofactors": [
                                {
                                    "cofactorCrossReference": {"database": "ChEBI", "id": "CHEBI:30413"},
                                    "name": "heme",
                                    "evidences": [
                                        {"evidenceCode": "ECO:0000256", "id": "ARBA00001971", "source": "ARBA"}
                                    ],
                                }
                            ],
                        },
                        {
                            "commentType": "FUNCTION",
                            "texts": [
                                {
                                    "value": "Component of the cytochrome c oxidase, the last enzyme in the mitochondrial electron transport chain which drives oxidative phosphorylation. The respiratory chain contains 3 multisubunit complexes succinate dehydrogenase (complex II, CII), ubiquinol-cytochrome c oxidoreductase (cytochrome b-c1 complex, complex III, CIII) and cytochrome c oxidase (complex IV, CIV), that cooperate to transfer electrons derived from NADH and succinate to molecular oxygen, creating an electrochemical gradient over the inner membrane that drives transmembrane transport and the ATP synthase. Cytochrome c oxidase is the component of the respiratory chain that catalyzes the reduction of oxygen to water. Electrons originating from reduced cytochrome c in the intermembrane space (IMS) are transferred via the dinuclear copper A center (CU(A)) of subunit 2 and heme A of subunit 1 to the active site in subunit 1, a binuclear center (BNC) formed by heme A3 and copper B (CU(B)). The BNC reduces molecular oxygen to 2 water molecules using 4 electrons from cytochrome c in the IMS and 4 protons from the mitochondrial matrix",
                                    "evidences": [
                                        {"evidenceCode": "ECO:0000256", "id": "RU000369", "source": "RuleBase"}
                                    ],
                                }
                            ],
                        },
                    ],
                    "geneLocations": [
                        {
                            "geneEncodingType": "Mitochondrion",
                            "evidences": [{"evidenceCode": "ECO:0000313", "id": "AHN64827.1", "source": "EMBL"}],
                        }
                    ],
                    "keywords": [
                        {
                            "category": "Ligand",
                            "name": "Copper",
                            "id": "KW-0186",
                            "evidences": [{"evidenceCode": "ECO:0000256", "id": "RU000369", "source": "RuleBase"}],
                        },
                        {
                            "category": "Biological process",
                            "name": "Electron transport",
                            "id": "KW-0249",
                            "evidences": [{"evidenceCode": "ECO:0000256", "id": "RU000369", "source": "RuleBase"}],
                        },
                        {
                            "category": "Ligand",
                            "name": "Heme",
                            "id": "KW-0349",
                            "evidences": [{"evidenceCode": "ECO:0000256", "id": "RU000369", "source": "RuleBase"}],
                        },
                        {
                            "category": "Ligand",
                            "name": "Iron",
                            "id": "KW-0408",
                            "evidences": [{"evidenceCode": "ECO:0000256", "id": "RU000369", "source": "RuleBase"}],
                        },
                        {
                            "category": "Cellular component",
                            "name": "Membrane",
                            "id": "KW-0472",
                            "evidences": [
                                {"evidenceCode": "ECO:0000256", "id": "RU000369", "source": "RuleBase"},
                                {"evidenceCode": "ECO:0000256", "id": "Phobius", "source": "SAM"},
                            ],
                        },
                        {
                            "category": "Ligand",
                            "name": "Metal-binding",
                            "id": "KW-0479",
                            "evidences": [{"evidenceCode": "ECO:0000256", "id": "RU000369", "source": "RuleBase"}],
                        },
                        {
                            "category": "Cellular component",
                            "name": "Mitochondrion",
                            "id": "KW-0496",
                            "evidences": [
                                {"evidenceCode": "ECO:0000256", "id": "RU000369", "source": "RuleBase"},
                                {"evidenceCode": "ECO:0000313", "id": "AHN64827.1", "source": "EMBL"},
                            ],
                        },
                        {
                            "category": "Cellular component",
                            "name": "Mitochondrion inner membrane",
                            "id": "KW-0999",
                            "evidences": [{"evidenceCode": "ECO:0000256", "id": "RU000369", "source": "RuleBase"}],
                        },
                        {
                            "category": "Biological process",
                            "name": "Respiratory chain",
                            "id": "KW-0679",
                            "evidences": [{"evidenceCode": "ECO:0000256", "id": "RU000369", "source": "RuleBase"}],
                        },
                        {
                            "category": "Domain",
                            "name": "Transmembrane",
                            "id": "KW-0812",
                            "evidences": [
                                {"evidenceCode": "ECO:0000256", "id": "RU000369", "source": "RuleBase"},
                                {"evidenceCode": "ECO:0000256", "id": "Phobius", "source": "SAM"},
                            ],
                        },
                        {
                            "category": "Domain",
                            "name": "Transmembrane helix",
                            "id": "KW-1133",
                            "evidences": [{"evidenceCode": "ECO:0000256", "id": "Phobius", "source": "SAM"}],
                        },
                        {
                            "category": "Biological process",
                            "name": "Transport",
                            "id": "KW-0813",
                            "evidences": [{"evidenceCode": "ECO:0000256", "id": "RU000369", "source": "RuleBase"}],
                        },
                    ],
                    "sequence": {
                        "value": "TLYMLFGVWCGMVGTGLSLLIRWELGTAGVFSDDHFYNVIVTAHAFVMIFFMVMPIMIGGFGNWMVPLLIGAPDMSFPRMNNMSFWLLPPSFLLLISSSLVEGGAGTGWTVYPPLSGLIGHSGASVDLAIFSLHLAGMSSILGAINFITTIFNMRSPGISLELMSLFVWSILVTVFLLLLSLPVLAGAITMLLTDRNFSTSFFDPAGGGDPILYQHLF",
                        "length": 218,
                        "molWeight": 23642,
                        "crc64": "33CDF182AB84C18E",
                        "md5": "25AB05A09758DF77890BC20192EFAE87",
                    },
                    "organism": {
                        "taxonId": 31229,
                        "commonName": "Snail",
                        "scientificName": "Helix lucorum",
                        "evidences": [{"evidenceCode": "ECO:0000313", "id": "AHN64827.1", "source": "EMBL"}],
                        "lineage": [
                            "Eukaryota",
                            "Metazoa",
                            "Spiralia",
                            "Lophotrochozoa",
                            "Mollusca",
                            "Gastropoda",
                            "Heterobranchia",
                            "Euthyneura",
                            "Panpulmonata",
                            "Eupulmonata",
                            "Stylommatophora",
                            "Helicina",
                            "Helicoidea",
                            "Helicidae",
                            "Helix",
                        ],
                    },
                    "proteinExistence": "3: Inferred from homology",
                    "uniProtkbId": "X2JFE9_HELLU",
                    "primaryAccession": "X2JFE9",
                    "references": [
                        {
                            "referenceComments": [
                                {
                                    "type": "STRAIN",
                                    "value": "Sn-14",
                                    "evidences": [
                                        {"evidenceCode": "ECO:0000313", "id": "QIU80631.1", "source": "EMBL"}
                                    ],
                                }
                            ],
                            "referenceNumber": 5,
                            "referencePositions": ["NUCLEOTIDE SEQUENCE"],
                            "citation": {
                                "firstPage": "0",
                                "lastPage": "345",
                                "volume": "13",
                                "citationCrossReferences": [{"database": "PubMed", "id": "32650821"}],
                                "authors": [
                                    "Dimzas D.",
                                    "Morelli S.",
                                    "Traversa D.",
                                    "Di Cesare A.",
                                    "Van Bourgonie Y.R.",
                                    "Breugelmans K.",
                                    "Backeljau T.",
                                    "di Regalbono A.F.",
                                    "Diakou A.",
                                ],
                                "publicationDate": "2020",
                                "title": "Intermediate gastropod hosts of major feline cardiopulmonary nematodes in an area of wildcat and domestic cat sympatry in Greece.",
                                "id": "32650821",
                                "journal": "Parasit. Vectors",
                                "citationType": "journal article",
                            },
                            "evidences": [{"evidenceCode": "ECO:0000313", "id": "QIU80631.1", "source": "EMBL"}],
                        },
                        {
                            "referenceComments": [
                                {
                                    "type": "STRAIN",
                                    "value": "LC18",
                                    "evidences": [
                                        {"evidenceCode": "ECO:0000313", "id": "AHN64827.1", "source": "EMBL"}
                                    ],
                                },
                                {
                                    "type": "STRAIN",
                                    "value": "LC3",
                                    "evidences": [
                                        {"evidenceCode": "ECO:0000313", "id": "AHN64824.1", "source": "EMBL"}
                                    ],
                                },
                                {
                                    "type": "STRAIN",
                                    "value": "LC37",
                                    "evidences": [
                                        {"evidenceCode": "ECO:0000313", "id": "AHN64826.1", "source": "EMBL"}
                                    ],
                                },
                            ],
                            "referenceNumber": 1,
                            "referencePositions": ["NUCLEOTIDE SEQUENCE"],
                            "citation": {
                                "firstPage": "72",
                                "lastPage": "91",
                                "volume": "171",
                                "authors": ["Korabek O.", "Jurickova L.", "Petrusek A."],
                                "publicationDate": "2014",
                                "title": "Resurrecting Helix straminea, a forgotten escargot with trans-Adriatic distribution: first insights into the genetic variation within the genus Helix (Gastropoda: Pulmonata).",
                                "id": "CI-22T6FP2MKNDTE",
                                "journal": "Zool. J. Linn. Soc.",
                                "citationType": "journal article",
                            },
                            "evidences": [{"evidenceCode": "ECO:0000313", "id": "AHN64827.1", "source": "EMBL"}],
                        },
                    ],
                    "features": [
                        {
                            "location": {
                                "start": {"value": 6, "modifier": "EXACT"},
                                "end": {"value": 25, "modifier": "EXACT"},
                            },
                            "type": "Transmembrane",
                            "description": "Helical",
                            "evidences": [{"evidenceCode": "ECO:0000256", "id": "Phobius", "source": "SAM"}],
                        },
                        {
                            "location": {
                                "start": {"value": 37, "modifier": "EXACT"},
                                "end": {"value": 66, "modifier": "EXACT"},
                            },
                            "type": "Transmembrane",
                            "description": "Helical",
                            "evidences": [{"evidenceCode": "ECO:0000256", "id": "Phobius", "source": "SAM"}],
                        },
                    ],
                    "extraAttributes": {
                        "countByCommentType": {
                            "FUNCTION": 1,
                            "CATALYTIC ACTIVITY": 1,
                            "COFACTOR": 1,
                            "PATHWAY": 1,
                            "SUBCELLULAR LOCATION": 1,
                            "SIMILARITY": 1,
                        },
                        "countByFeatureType": {"Transmembrane": 5, "Domain": 1, "Non-terminal residue": 2},
                        "uniParcId": "UPI000438205C",
                    },
                },
                {
                    "entryAudit": {
                        "sequenceVersion": 1,
                        "firstPublicDate": dt.date(2014, 5, 14),
                        "lastAnnotationUpdateDate": dt.date(2026, 6, 10),
                        "lastSequenceUpdateDate": dt.date(2014, 5, 14),
                        "entryVersion": 49,
                    },
                    "entryType": "UniProtKB unreviewed (TrEMBL)",
                    "annotationScore": 4.0,
                    "proteinDescription": {
                        "alternativeNames": [
                            {
                                "fullName": {
                                    "value": "Hemagglutinin",
                                    "evidences": [
                                        {"evidenceCode": "ECO:0000256", "id": "MF_04132", "source": "HAMAP-Rule"}
                                    ],
                                }
                            }
                        ],
                        "recommendedName": {
                            "fullName": {
                                "value": "Outer capsid protein VP4",
                                "evidences": [
                                    {"evidenceCode": "ECO:0000256", "id": "MF_04132", "source": "HAMAP-Rule"}
                                ],
                            }
                        },
                        "contains": [
                            {
                                "recommendedName": {
                                    "fullName": {
                                        "value": "Outer capsid protein VP8*",
                                        "evidences": [
                                            {"evidenceCode": "ECO:0000256", "id": "MF_04132", "source": "HAMAP-Rule"}
                                        ],
                                    }
                                }
                            },
                            {
                                "recommendedName": {
                                    "fullName": {
                                        "value": "Outer capsid protein VP5*",
                                        "evidences": [
                                            {"evidenceCode": "ECO:0000256", "id": "MF_04132", "source": "HAMAP-Rule"}
                                        ],
                                    }
                                }
                            },
                        ],
                    },
                    "uniProtKBCrossReferences": [
                        {
                            "database": "EMBL",
                            "properties": [
                                {"key": "ProteinId", "value": "AHL44736.1"},
                                {"key": "Status", "value": "-"},
                                {"key": "MoleculeType", "value": "Genomic_RNA"},
                            ],
                            "id": "KJ187602",
                        },
                        {
                            "database": "GO",
                            "properties": [
                                {
                                    "key": "GoTerm",
                                    "value": "C:host cell endoplasmic reticulum-Golgi intermediate compartment",
                                },
                                {"key": "GoEvidenceType", "value": "IEA:UniProtKB-SubCell"},
                            ],
                            "id": "GO:0044172",
                        },
                    ],
                    "comments": [
                        {
                            "commentType": "SUBCELLULAR LOCATION",
                            "note": {
                                "texts": [
                                    {
                                        "value": "Outer capsid protein",
                                        "evidences": [
                                            {"evidenceCode": "ECO:0000256", "id": "MF_04132", "source": "HAMAP-Rule"}
                                        ],
                                    }
                                ]
                            },
                            "molecule": "Outer capsid protein VP5*",
                            "subcellularLocations": [
                                {
                                    "location": {
                                        "id": "SL-0274",
                                        "value": "Virion",
                                        "evidences": [
                                            {"evidenceCode": "ECO:0000256", "id": "MF_04132", "source": "HAMAP-Rule"}
                                        ],
                                    }
                                }
                            ],
                        },
                        {
                            "commentType": "FUNCTION",
                            "texts": [
                                {
                                    "value": "Outer capsid protein VP4: Spike-forming protein that mediates virion attachment to the host epithelial cell receptors and plays a major role in cell penetration, determination of host range restriction and virulence. Rotavirus attachment and entry into the host cell probably involves multiple sequential contacts between the outer capsid proteins VP4 and VP7, and the cell receptors. It is subsequently lost, together with VP7, following virus entry into the host cell. Following entry into the host cell, low intracellular or intravesicular Ca(2+) concentration probably causes the calcium-stabilized VP7 trimers to dissociate from the virion. This step is probably necessary for the membrane-disrupting entry step and the release of VP4, which is locked onto the virion by VP7. During the virus exit from the host cell, VP4 seems to be required to target the newly formed virions to the host cell lipid rafts",
                                    "evidences": [
                                        {"evidenceCode": "ECO:0000256", "id": "MF_04132", "source": "HAMAP-Rule"}
                                    ],
                                }
                            ],
                        },
                    ],
                    "keywords": [
                        {
                            "category": "Cellular component",
                            "name": "Capsid protein",
                            "id": "KW-0167",
                            "evidences": [
                                {"evidenceCode": "ECO:0000256", "id": "ARBA00022561", "source": "ARBA"},
                                {"evidenceCode": "ECO:0000256", "id": "MF_04132", "source": "HAMAP-Rule"},
                            ],
                        },
                        {
                            "category": "Domain",
                            "name": "Coiled coil",
                            "id": "KW-0175",
                            "evidences": [
                                {"evidenceCode": "ECO:0000256", "id": "ARBA00023054", "source": "ARBA"},
                                {"evidenceCode": "ECO:0000256", "id": "MF_04132", "source": "HAMAP-Rule"},
                            ],
                        },
                        {
                            "category": "PTM",
                            "name": "Disulfide bond",
                            "id": "KW-1015",
                            "evidences": [{"evidenceCode": "ECO:0000256", "id": "MF_04132", "source": "HAMAP-Rule"}],
                        },
                        {
                            "category": "Molecular function",
                            "name": "Hemagglutinin",
                            "id": "KW-0348",
                            "evidences": [
                                {"evidenceCode": "ECO:0000256", "id": "ARBA00022546", "source": "ARBA"},
                                {"evidenceCode": "ECO:0000256", "id": "MF_04132", "source": "HAMAP-Rule"},
                            ],
                        },
                        {
                            "category": "Cellular component",
                            "name": "Host cell membrane",
                            "id": "KW-1032",
                            "evidences": [
                                {"evidenceCode": "ECO:0000256", "id": "ARBA00022511", "source": "ARBA"},
                                {"evidenceCode": "ECO:0000256", "id": "MF_04132", "source": "HAMAP-Rule"},
                            ],
                        },
                        {
                            "category": "Cellular component",
                            "name": "Host cytoplasm",
                            "id": "KW-1035",
                            "evidences": [
                                {"evidenceCode": "ECO:0000256", "id": "ARBA00023200", "source": "ARBA"},
                                {"evidenceCode": "ECO:0000256", "id": "MF_04132", "source": "HAMAP-Rule"},
                            ],
                        },
                        {
                            "category": "Cellular component",
                            "name": "Host cytoskeleton",
                            "id": "KW-1037",
                            "evidences": [
                                {"evidenceCode": "ECO:0000256", "id": "ARBA00023111", "source": "ARBA"},
                                {"evidenceCode": "ECO:0000256", "id": "MF_04132", "source": "HAMAP-Rule"},
                            ],
                        },
                        {
                            "category": "Cellular component",
                            "name": "Host endoplasmic reticulum",
                            "id": "KW-1038",
                            "evidences": [
                                {"evidenceCode": "ECO:0000256", "id": "ARBA00023184", "source": "ARBA"},
                                {"evidenceCode": "ECO:0000256", "id": "MF_04132", "source": "HAMAP-Rule"},
                            ],
                        },
                        {
                            "category": "Cellular component",
                            "name": "Host membrane",
                            "id": "KW-1043",
                            "evidences": [
                                {"evidenceCode": "ECO:0000256", "id": "ARBA00022870", "source": "ARBA"},
                                {"evidenceCode": "ECO:0000256", "id": "MF_04132", "source": "HAMAP-Rule"},
                            ],
                        },
                        {
                            "category": "Biological process",
                            "name": "Host-virus interaction",
                            "id": "KW-0945",
                            "evidences": [
                                {"evidenceCode": "ECO:0000256", "id": "ARBA00022581", "source": "ARBA"},
                                {"evidenceCode": "ECO:0000256", "id": "MF_04132", "source": "HAMAP-Rule"},
                            ],
                        },
                        {
                            "category": "Cellular component",
                            "name": "Membrane",
                            "id": "KW-0472",
                            "evidences": [
                                {"evidenceCode": "ECO:0000256", "id": "ARBA00023136", "source": "ARBA"},
                                {"evidenceCode": "ECO:0000256", "id": "MF_04132", "source": "HAMAP-Rule"},
                            ],
                        },
                        {
                            "category": "Cellular component",
                            "name": "Outer capsid protein",
                            "id": "KW-1152",
                            "evidences": [
                                {"evidenceCode": "ECO:0000256", "id": "ARBA00022770", "source": "ARBA"},
                                {"evidenceCode": "ECO:0000256", "id": "MF_04132", "source": "HAMAP-Rule"},
                            ],
                        },
                        {
                            "category": "Biological process",
                            "name": "Viral attachment to host cell",
                            "id": "KW-1161",
                            "evidences": [
                                {"evidenceCode": "ECO:0000256", "id": "ARBA00022804", "source": "ARBA"},
                                {"evidenceCode": "ECO:0000256", "id": "MF_04132", "source": "HAMAP-Rule"},
                            ],
                        },
                        {
                            "category": "Biological process",
                            "name": "Viral penetration into host cytoplasm",
                            "id": "KW-1162",
                            "evidences": [
                                {"evidenceCode": "ECO:0000256", "id": "ARBA00022595", "source": "ARBA"},
                                {"evidenceCode": "ECO:0000256", "id": "MF_04132", "source": "HAMAP-Rule"},
                            ],
                        },
                        {
                            "category": "Biological process",
                            "name": "Viral penetration via permeabilization of host membrane",
                            "id": "KW-1173",
                            "evidences": [
                                {"evidenceCode": "ECO:0000256", "id": "ARBA00022648", "source": "ARBA"},
                                {"evidenceCode": "ECO:0000256", "id": "MF_04132", "source": "HAMAP-Rule"},
                            ],
                        },
                        {
                            "category": "Cellular component",
                            "name": "Virion",
                            "id": "KW-0946",
                            "evidences": [
                                {"evidenceCode": "ECO:0000256", "id": "ARBA00022844", "source": "ARBA"},
                                {"evidenceCode": "ECO:0000256", "id": "MF_04132", "source": "HAMAP-Rule"},
                            ],
                        },
                        {
                            "category": "Biological process",
                            "name": "Virus entry into host cell",
                            "id": "KW-1160",
                            "evidences": [
                                {"evidenceCode": "ECO:0000256", "id": "ARBA00023296", "source": "ARBA"},
                                {"evidenceCode": "ECO:0000256", "id": "MF_04132", "source": "HAMAP-Rule"},
                            ],
                        },
                    ],
                    "sequence": {
                        "value": "MASLIYRQLLSNSYVTNISDEVNEIGNKKTTNVTVNPGPFAQTGYAPVNWGHGELPDSTLVQPTLDGPYQPTSLNLPVDYWMLIAPTREGKVAEGTNTTDRWFACVLVEPNVQNTQRQYVLDGQNVQLNVSNDSSTSWKFILFIKLTPDGTYTQYSTLSTPHKLCAWMKRDNRVYWYQGATPNASESYYLTINNDNSNVSSDAEFYLIPQSQTAMCTQYINNGLPPIQNTRNIVPVNITSRQIKDIRAQMNEDIVISKTSLWKEMQYNRDIIIRFKFANSIIKSGGLGYKWSEISFKPMNYQYTYTRDEEEVTAHTTCSVNGVNDFNYNGGTLPTDFAISRFEVIKENSYVYVDYWDDSQAFRNMVYVRSLAANLNDVVCSGGSYSFALPVGNHPVMSGGAVTLTSAGVTLSTQYTDYVSLNSLRFRFRLAVSEPSFSISRTRMSGIYGLPAVNPNNNAEYYEVAGRFSLISLVPTNDDYQTPIANSVTVRQDLERQLGELREEFNSLSQEIAVSQLIDLATLPLDMFSMFSGIKSTVEAVKSMTTNVMKRFKTSSLANAISDLTSNMSEAASSVRLTSVRSVGAITLPRARVSLQVGDDLRSMQDVSTQVSNVSRNLRLKEFTTQTDTLSFDDISAAVLKTKLDKSTQISQQTMPDIITESSEKFIPKRSYRIVDEDTAFETGIDGTFYAYKVDTFNEIPFDMERFNKLITDPPVLSAIIDFKTLKNLNDNYGITKKQAMELLHSNPKTLKEFINDNNPIIRNRIENLISQCRL",
                        "length": 775,
                        "molWeight": 87160,
                        "crc64": "E8FC8398CFF982A6",
                        "md5": "65E31E3EC001110F2507BA47DB99CEDF",
                    },
                    "organism": {
                        "taxonId": 10941,
                        "scientificName": "Human rotavirus A",
                        "evidences": [{"evidenceCode": "ECO:0000313", "id": "AHL44736.1", "source": "EMBL"}],
                        "lineage": [
                            "Viruses",
                            "Riboviria",
                            "Orthornavirae",
                            "Duplornaviricota",
                            "Resentoviricetes",
                            "Reovirales",
                            "Sedoreoviridae",
                            "Rotavirus",
                            "Rotavirus alphagastroenteritidis",
                            "Rotavirus A",
                        ],
                    },
                    "proteinExistence": "3: Inferred from homology",
                    "uniProtkbId": "W8Q8A4_9REOV",
                    "primaryAccession": "W8Q8A4",
                    "references": [
                        {
                            "referenceComments": [
                                {
                                    "type": "STRAIN",
                                    "value": "CAU12-2-51",
                                    "evidences": [
                                        {"evidenceCode": "ECO:0000313", "id": "AHL44736.1", "source": "EMBL"}
                                    ],
                                }
                            ],
                            "referenceNumber": 1,
                            "referencePositions": ["NUCLEOTIDE SEQUENCE [LARGE SCALE GENOMIC DNA]"],
                            "citation": {
                                "firstPage": "E97127",
                                "lastPage": "E97127",
                                "volume": "9",
                                "citationCrossReferences": [{"database": "PubMed", "id": "24818762"}],
                                "authors": ["Jeong S.", "Than V.T.", "Lim I.", "Kim W."],
                                "publicationDate": "2014",
                                "title": "Whole-Genome Analysis of a Rare Human Korean G3P Rotavirus Strain Suggests a Complex Evolutionary Origin Potentially Involving Reassortment Events between Feline and Bovine Rotaviruses.",
                                "id": "24818762",
                                "journal": "PLoS ONE",
                                "citationType": "journal article",
                            },
                            "evidences": [{"evidenceCode": "ECO:0000313", "id": "AHL44736.1", "source": "EMBL"}],
                        }
                    ],
                    "features": [
                        {
                            "featureId": "PRO_5023367224",
                            "location": {
                                "start": {"value": 1, "modifier": "EXACT"},
                                "end": {"value": 775, "modifier": "EXACT"},
                            },
                            "type": "Chain",
                            "description": "Outer capsid protein VP4",
                            "evidences": [{"evidenceCode": "ECO:0000256", "id": "MF_04132", "source": "HAMAP-Rule"}],
                        },
                        {
                            "featureId": "PRO_5029066481",
                            "location": {
                                "start": {"value": 1, "modifier": "EXACT"},
                                "end": {"value": 231, "modifier": "EXACT"},
                            },
                            "type": "Chain",
                            "description": "Outer capsid protein VP8*",
                            "evidences": [{"evidenceCode": "ECO:0000256", "id": "MF_04132", "source": "HAMAP-Rule"}],
                        },
                    ],
                    "extraAttributes": {
                        "countByCommentType": {
                            "FUNCTION": 3,
                            "SUBUNIT": 1,
                            "SUBCELLULAR LOCATION": 4,
                            "DOMAIN": 1,
                            "PTM": 1,
                            "MISCELLANEOUS": 2,
                            "SIMILARITY": 1,
                            "CAUTION": 1,
                        },
                        "countByFeatureType": {
                            "Chain": 3,
                            "Domain": 3,
                            "Region": 3,
                            "Coiled coil": 1,
                            "Motif": 1,
                            "Site": 3,
                            "Disulfide bond": 1,
                        },
                        "uniParcId": "UPI00042F3651",
                    },
                },
                {
                    "entryAudit": {
                        "sequenceVersion": 1,
                        "firstPublicDate": dt.date(2014, 5, 14),
                        "lastAnnotationUpdateDate": dt.date(2026, 6, 10),
                        "lastSequenceUpdateDate": dt.date(2014, 5, 14),
                        "entryVersion": 30,
                    },
                    "entryType": "UniProtKB unreviewed (TrEMBL)",
                    "annotationScore": 3.0,
                    "proteinDescription": {
                        "alternativeNames": [
                            {
                                "fullName": {
                                    "value": "NCVP3",
                                    "evidences": [
                                        {"evidenceCode": "ECO:0000256", "id": "MF_04089", "source": "HAMAP-Rule"}
                                    ],
                                }
                            },
                            {
                                "shortNames": [
                                    {
                                        "value": "NS35",
                                        "evidences": [
                                            {"evidenceCode": "ECO:0000256", "id": "MF_04089", "source": "HAMAP-Rule"}
                                        ],
                                    }
                                ],
                                "fullName": {
                                    "value": "Non-structural RNA-binding protein 35",
                                    "evidences": [
                                        {"evidenceCode": "ECO:0000256", "id": "MF_04089", "source": "HAMAP-Rule"}
                                    ],
                                },
                            },
                        ],
                        "recommendedName": {
                            "shortNames": [
                                {
                                    "value": "NSP2",
                                    "evidences": [
                                        {"evidenceCode": "ECO:0000256", "id": "MF_04089", "source": "HAMAP-Rule"}
                                    ],
                                }
                            ],
                            "ecNumbers": [
                                {
                                    "value": "3.6.4.-",
                                    "evidences": [
                                        {"evidenceCode": "ECO:0000256", "id": "MF_04089", "source": "HAMAP-Rule"}
                                    ],
                                }
                            ],
                            "fullName": {
                                "value": "Non-structural protein 2",
                                "evidences": [
                                    {"evidenceCode": "ECO:0000256", "id": "MF_04089", "source": "HAMAP-Rule"}
                                ],
                            },
                        },
                    },
                    "uniProtKBCrossReferences": [
                        {
                            "database": "EMBL",
                            "properties": [
                                {"key": "ProteinId", "value": "AHL44728.1"},
                                {"key": "Status", "value": "-"},
                                {"key": "MoleculeType", "value": "Genomic_RNA"},
                            ],
                            "id": "KJ187595",
                        },
                        {
                            "database": "GO",
                            "properties": [
                                {"key": "GoTerm", "value": "C:host cell cytoplasm"},
                                {"key": "GoEvidenceType", "value": "IEA:UniProtKB-SubCell"},
                            ],
                            "id": "GO:0030430",
                        },
                    ],
                    "comments": [
                        {
                            "commentType": "SUBCELLULAR LOCATION",
                            "note": {
                                "texts": [
                                    {
                                        "value": "Found in spherical cytoplasmic structures, called viral factories, that appear early after infection and are the site of viral replication and packaging",
                                        "evidences": [
                                            {"evidenceCode": "ECO:0000256", "id": "MF_04089", "source": "HAMAP-Rule"}
                                        ],
                                    }
                                ]
                            },
                            "subcellularLocations": [
                                {
                                    "location": {
                                        "id": "SL-0381",
                                        "value": "Host cytoplasm",
                                        "evidences": [
                                            {"evidenceCode": "ECO:0000256", "id": "MF_04089", "source": "HAMAP-Rule"}
                                        ],
                                    }
                                }
                            ],
                        },
                        {
                            "commentType": "COFACTOR",
                            "cofactors": [
                                {
                                    "cofactorCrossReference": {"database": "ChEBI", "id": "CHEBI:18420"},
                                    "name": "Mg(2+)",
                                    "evidences": [
                                        {"evidenceCode": "ECO:0000256", "id": "MF_04089", "source": "HAMAP-Rule"},
                                        {"evidenceCode": "ECO:0000256", "id": "RU364009", "source": "RuleBase"},
                                    ],
                                }
                            ],
                        },
                        {
                            "commentType": "FUNCTION",
                            "texts": [
                                {
                                    "value": "Participates in replication and packaging of the viral genome. Plays a crucial role, together with NSP5, in the formation of virus factories (viroplasms) which are large inclusions in the host cytoplasm where replication intermediates are assembled and viral RNA replication takes place. Displays ssRNA binding, NTPase, RNA triphosphatase (RTPase) and ATP-independent helix-unwinding activities. The unwinding activity may prepare and organize plus-strand RNAs for packaging and replication by removing interfering secondary structures. The RTPase activity plays a role in the removal of the gamma-phosphate from the rotavirus RNA minus strands of dsRNA genome segments. Participates in the selective exclusion of host proteins from stress granules (SG) and P bodies (PB). Participates also in the sequestration of these remodeled organelles in viral factories",
                                    "evidences": [
                                        {"evidenceCode": "ECO:0000256", "id": "MF_04089", "source": "HAMAP-Rule"}
                                    ],
                                }
                            ],
                        },
                    ],
                    "keywords": [
                        {
                            "category": "Ligand",
                            "name": "ATP-binding",
                            "id": "KW-0067",
                            "evidences": [
                                {"evidenceCode": "ECO:0000256", "id": "ARBA00022840", "source": "ARBA"},
                                {"evidenceCode": "ECO:0000256", "id": "MF_04089", "source": "HAMAP-Rule"},
                            ],
                        },
                        {
                            "category": "Cellular component",
                            "name": "Host cytoplasm",
                            "id": "KW-1035",
                            "evidences": [
                                {"evidenceCode": "ECO:0000256", "id": "ARBA00023200", "source": "ARBA"},
                                {"evidenceCode": "ECO:0000256", "id": "MF_04089", "source": "HAMAP-Rule"},
                            ],
                        },
                        {
                            "category": "Molecular function",
                            "name": "Hydrolase",
                            "id": "KW-0378",
                            "evidences": [
                                {"evidenceCode": "ECO:0000256", "id": "ARBA00022801", "source": "ARBA"},
                                {"evidenceCode": "ECO:0000256", "id": "MF_04089", "source": "HAMAP-Rule"},
                            ],
                        },
                        {
                            "category": "Ligand",
                            "name": "Magnesium",
                            "id": "KW-0460",
                            "evidences": [
                                {"evidenceCode": "ECO:0000256", "id": "ARBA00022842", "source": "ARBA"},
                                {"evidenceCode": "ECO:0000256", "id": "MF_04089", "source": "HAMAP-Rule"},
                            ],
                        },
                        {
                            "category": "Ligand",
                            "name": "Metal-binding",
                            "id": "KW-0479",
                            "evidences": [
                                {"evidenceCode": "ECO:0000256", "id": "ARBA00022723", "source": "ARBA"},
                                {"evidenceCode": "ECO:0000256", "id": "MF_04089", "source": "HAMAP-Rule"},
                            ],
                        },
                        {
                            "category": "Ligand",
                            "name": "Nucleotide-binding",
                            "id": "KW-0547",
                            "evidences": [
                                {"evidenceCode": "ECO:0000256", "id": "ARBA00022741", "source": "ARBA"},
                                {"evidenceCode": "ECO:0000256", "id": "MF_04089", "source": "HAMAP-Rule"},
                            ],
                        },
                        {
                            "category": "Molecular function",
                            "name": "RNA-binding",
                            "id": "KW-0694",
                            "evidences": [
                                {"evidenceCode": "ECO:0000256", "id": "ARBA00022884", "source": "ARBA"},
                                {"evidenceCode": "ECO:0000256", "id": "MF_04089", "source": "HAMAP-Rule"},
                            ],
                        },
                    ],
                    "sequence": {
                        "value": "MAELACFCYPHLENDSYKFIPFNSLAIKCMLTAKVDKKDQDKFYNSIVYGITPPPQFKKRYNTNDNSRGMNYETPMFNKVAVLICEALNSIKVTQSDVANVLSKVVSVRHLENLVLRRENHQDVLFHSKELLLKSVLIAIGHSKEIETTATAEGGEIVFQNAAFTMWKLTYLEHKLMPILDQNFIEYKITMNEDKPISESHVKELIAELRWQYNKFAVITHGKGHYRVVKYSSVANHADRVYATFKSNNKNGSMTEFNLLDQRIIWQNWYAFTSSMKQGNTLEICKKLLFQKMKRESNPFKGLSTDRKMDEVSQIGI",
                        "length": 317,
                        "molWeight": 36673,
                        "crc64": "81A32DF875978D2E",
                        "md5": "451FD69051210DF8F2D857E25AEB19CC",
                    },
                    "organism": {
                        "taxonId": 10941,
                        "scientificName": "Human rotavirus A",
                        "evidences": [{"evidenceCode": "ECO:0000313", "id": "AHL44728.1", "source": "EMBL"}],
                        "lineage": [
                            "Viruses",
                            "Riboviria",
                            "Orthornavirae",
                            "Duplornaviricota",
                            "Resentoviricetes",
                            "Reovirales",
                            "Sedoreoviridae",
                            "Rotavirus",
                            "Rotavirus alphagastroenteritidis",
                            "Rotavirus A",
                        ],
                    },
                    "proteinExistence": "3: Inferred from homology",
                    "uniProtkbId": "W8QKB0_9REOV",
                    "primaryAccession": "W8QKB0",
                    "references": [
                        {
                            "referenceComments": [
                                {
                                    "type": "STRAIN",
                                    "value": "CAU12-2-51",
                                    "evidences": [
                                        {"evidenceCode": "ECO:0000313", "id": "AHL44728.1", "source": "EMBL"}
                                    ],
                                }
                            ],
                            "referenceNumber": 1,
                            "referencePositions": ["NUCLEOTIDE SEQUENCE [LARGE SCALE GENOMIC DNA]"],
                            "citation": {
                                "firstPage": "E97127",
                                "lastPage": "E97127",
                                "volume": "9",
                                "citationCrossReferences": [{"database": "PubMed", "id": "24818762"}],
                                "authors": ["Jeong S.", "Than V.T.", "Lim I.", "Kim W."],
                                "publicationDate": "2014",
                                "title": "Whole-Genome Analysis of a Rare Human Korean G3P Rotavirus Strain Suggests a Complex Evolutionary Origin Potentially Involving Reassortment Events between Feline and Bovine Rotaviruses.",
                                "id": "24818762",
                                "journal": "PLoS ONE",
                                "citationType": "journal article",
                            },
                            "evidences": [{"evidenceCode": "ECO:0000313", "id": "AHL44728.1", "source": "EMBL"}],
                        }
                    ],
                    "features": [
                        {
                            "ligand": {"name": "ATP", "id": "ChEBI:CHEBI:30616"},
                            "featureCrossReferences": [{"database": "ChEBI", "id": "CHEBI:30616"}],
                            "location": {
                                "start": {"value": 107, "modifier": "EXACT"},
                                "end": {"value": 109, "modifier": "EXACT"},
                            },
                            "type": "Binding site",
                            "description": "",
                            "evidences": [{"evidenceCode": "ECO:0000256", "id": "MF_04089", "source": "HAMAP-Rule"}],
                        },
                        {
                            "location": {
                                "start": {"value": 2, "modifier": "EXACT"},
                                "end": {"value": 142, "modifier": "EXACT"},
                            },
                            "type": "Domain",
                            "description": "Rotavirus non-structural protein 35 N-terminal",
                            "evidences": [{"evidenceCode": "ECO:0000259", "id": "PF21067", "source": "Pfam"}],
                        },
                    ],
                    "extraAttributes": {
                        "countByCommentType": {
                            "FUNCTION": 1,
                            "COFACTOR": 1,
                            "SUBUNIT": 1,
                            "SUBCELLULAR LOCATION": 1,
                            "SIMILARITY": 1,
                        },
                        "countByFeatureType": {"Domain": 2, "Region": 1, "Active site": 1, "Binding site": 4},
                        "uniParcId": "UPI00042E6D38",
                    },
                },
                {
                    "entryAudit": {
                        "sequenceVersion": 1,
                        "firstPublicDate": dt.date(2014, 4, 16),
                        "lastAnnotationUpdateDate": dt.date(2026, 9, 2),
                        "lastSequenceUpdateDate": dt.date(2014, 4, 16),
                        "entryVersion": 45,
                    },
                    "entryType": "UniProtKB unreviewed (TrEMBL)",
                    "annotationScore": 2.0,
                    "proteinDescription": {
                        "submissionNames": [
                            {
                                "fullName": {
                                    "value": "Feline leukemia virus subgroup C receptor-related protein",
                                    "evidences": [
                                        {"evidenceCode": "ECO:0000313", "id": "EUB57593.1", "source": "EMBL"}
                                    ],
                                }
                            }
                        ]
                    },
                    "uniProtKBCrossReferences": [
                        {
                            "database": "EMBL",
                            "properties": [
                                {"key": "ProteinId", "value": "EUB57593.1"},
                                {"key": "Status", "value": "-"},
                                {"key": "MoleculeType", "value": "Genomic_DNA"},
                            ],
                            "id": "APAU02000080",
                        },
                        {
                            "database": "RefSeq",
                            "properties": [{"key": "NucleotideSequenceId", "value": "XM_024496784.1"}],
                            "id": "XP_024348789.1",
                        },
                    ],
                    "genes": [
                        {
                            "orfNames": [
                                {
                                    "value": "EGR_07535",
                                    "evidences": [
                                        {"evidenceCode": "ECO:0000313", "id": "EUB57593.1", "source": "EMBL"}
                                    ],
                                }
                            ]
                        }
                    ],
                    "comments": [
                        {
                            "commentType": "SUBCELLULAR LOCATION",
                            "subcellularLocations": [
                                {
                                    "topology": {
                                        "id": "SL-9909",
                                        "value": "Multi-pass membrane protein",
                                        "evidences": [
                                            {"evidenceCode": "ECO:0000256", "id": "ARBA00004141", "source": "ARBA"}
                                        ],
                                    },
                                    "location": {
                                        "id": "SL-0162",
                                        "value": "Membrane",
                                        "evidences": [
                                            {"evidenceCode": "ECO:0000256", "id": "ARBA00004141", "source": "ARBA"}
                                        ],
                                    },
                                }
                            ],
                        },
                        {
                            "commentType": "CAUTION",
                            "texts": [
                                {
                                    "value": "The sequence shown here is derived from an EMBL/GenBank/DDBJ whole genome shotgun (WGS) entry which is preliminary data",
                                    "evidences": [
                                        {"evidenceCode": "ECO:0000313", "id": "EUB57593.1", "source": "EMBL"}
                                    ],
                                }
                            ],
                        },
                    ],
                    "keywords": [
                        {
                            "category": "Cellular component",
                            "name": "Membrane",
                            "id": "KW-0472",
                            "evidences": [
                                {"evidenceCode": "ECO:0000256", "id": "ARBA00023136", "source": "ARBA"},
                                {"evidenceCode": "ECO:0000256", "id": "Phobius", "source": "SAM"},
                            ],
                        },
                        {
                            "category": "Molecular function",
                            "name": "Receptor",
                            "id": "KW-0675",
                            "evidences": [{"evidenceCode": "ECO:0000313", "id": "EUB57593.1", "source": "EMBL"}],
                        },
                        {
                            "category": "Technical term",
                            "name": "Reference proteome",
                            "id": "KW-1185",
                            "evidences": [{"evidenceCode": "ECO:0000313", "id": "UP000019149", "source": "Proteomes"}],
                        },
                        {
                            "category": "Domain",
                            "name": "Transmembrane",
                            "id": "KW-0812",
                            "evidences": [
                                {"evidenceCode": "ECO:0000256", "id": "ARBA00022692", "source": "ARBA"},
                                {"evidenceCode": "ECO:0000256", "id": "Phobius", "source": "SAM"},
                            ],
                        },
                        {
                            "category": "Domain",
                            "name": "Transmembrane helix",
                            "id": "KW-1133",
                            "evidences": [
                                {"evidenceCode": "ECO:0000256", "id": "ARBA00022989", "source": "ARBA"},
                                {"evidenceCode": "ECO:0000256", "id": "Phobius", "source": "SAM"},
                            ],
                        },
                    ],
                    "sequence": {
                        "value": "MPTPLTHTAYRSPPQEEKINISLYRHRKPKMKSATIATTFIFPNKTYLTCIFAKTQPMRAARGQSKNKGPQQNGSLVPPLDANANPALDVNLGRFSEEEREAILTVVKRDLEIRCMEKYRLKKIRSGLLQEDSQAPLSLPGSANACTICRGRFIIFLNPRVTCSLCRREVCRRCTKAYNGEMLCRICSHDIFYRAVKCPWFYDSSPDKLCGHASDTIVKSLFKDNLPVLNGLTEEQLHKALSNYLKPDRETYVNGVVITLEVMLRIENEQIRTFTKRYQEVRSTAVNALNKVRGTAMKNGQEDSEKEVDRITSQFLQQTREALRKLLQMLCITEEKYKLSVHNSRQVNTATRVLEITQKQVEQLVGHKIQIPDEYTNVEVEEDLESFVASVASGPEEFFANVLLEDLTKAMRNSISHGRNSRAPLSSDQQGKDVAIAWLSMLYMLVYIPMIFPATWLLNHYGLRVSILIGATLNMLGAWIKCLSMELSQPTSSPASNASFPLLMVAQLVCALGQVFLLGVPAQLAATWFSKSELAMATAIGVGCALGFGLPPLMVPAVTSSTGVADFEDFRKGFRIMFYGGAAIMSFDLLLVAIFFKEEPEIAPSRAQYKRILQRRAQLAGDKPDEADFAPAFDHESSVLTAEESVLVNQSYFHQVAHSFKCVSFIYLNICYGVNTGVYYEIGTLLNSIVAEFFPTAQGARMELPNLERCVKKSPSGVKQINVVKDGRIEAISTGDQFCTSPGSEDVEGSDELSLNLSSETEQVAIGWIGFSMVIAGLVGSIVAGVVLKKTGLYRLVLIIFYFLSVISMGAFMGSLYSNLIGTVFLTMILLGFFQSGFLPLGFEYAAEITYPIDEGLTSGILNTSAHIFGIILTQVATAMIGNYGALPTNIFILVCMVIAGVPACFMKDDLKRQRAHEKMRVEVEANSGDEFKYSSISKTKDV",
                        "length": 943,
                        "molWeight": 104642,
                        "crc64": "EBEC2FBABAA7A2A2",
                        "md5": "52E715C9787B9CD778FA5533664DC417",
                    },
                    "organism": {
                        "taxonId": 6210,
                        "commonName": "Hydatid tapeworm",
                        "scientificName": "Echinococcus granulosus",
                        "evidences": [
                            {"evidenceCode": "ECO:0000313", "id": "EUB57593.1", "source": "EMBL"},
                            {"evidenceCode": "ECO:0000313", "id": "UP000019149", "source": "Proteomes"},
                        ],
                        "lineage": [
                            "Eukaryota",
                            "Metazoa",
                            "Spiralia",
                            "Lophotrochozoa",
                            "Platyhelminthes",
                            "Rhabditophora",
                            "Neodermata",
                            "Cestoda",
                            "Eucestoda",
                            "Cyclophyllidea",
                            "Taeniidae",
                            "Echinococcus",
                            "Echinococcus granulosus group",
                        ],
                    },
                    "proteinExistence": "4: Predicted",
                    "uniProtkbId": "W6U8K5_ECHGR",
                    "primaryAccession": "W6U8K5",
                    "references": [
                        {
                            "referenceNumber": 1,
                            "referencePositions": ["NUCLEOTIDE SEQUENCE [LARGE SCALE GENOMIC DNA]"],
                            "citation": {
                                "firstPage": "1168",
                                "lastPage": "1175",
                                "volume": "45",
                                "citationCrossReferences": [
                                    {"database": "PubMed", "id": "24013640"},
                                    {"database": "DOI", "id": "10.1038/ng.2757"},
                                ],
                                "authors": [
                                    "Zheng H.",
                                    "Zhang W.",
                                    "Zhang L.",
                                    "Zhang Z.",
                                    "Li J.",
                                    "Lu G.",
                                    "Zhu Y.",
                                    "Wang Y.",
                                    "Huang Y.",
                                    "Liu J.",
                                    "Kang H.",
                                    "Chen J.",
                                    "Wang L.",
                                    "Chen A.",
                                    "Yu S.",
                                    "Gao Z.",
                                    "Jin L.",
                                    "Gu W.",
                                    "Wang Z.",
                                    "Zhao L.",
                                    "Shi B.",
                                    "Wen H.",
                                    "Lin R.",
                                    "Jones M.K.",
                                    "Brejova B.",
                                    "Vinar T.",
                                    "Zhao G.",
                                    "McManus D.P.",
                                    "Chen Z.",
                                    "Zhou Y.",
                                    "Wang S.",
                                ],
                                "publicationDate": "2013",
                                "title": "The genome of the hydatid tapeworm Echinococcus granulosus.",
                                "id": "24013640",
                                "journal": "Nat. Genet.",
                                "citationType": "journal article",
                            },
                            "evidences": [
                                {"evidenceCode": "ECO:0000313", "id": "EUB57593.1", "source": "EMBL"},
                                {"evidenceCode": "ECO:0000313", "id": "UP000019149", "source": "Proteomes"},
                            ],
                        }
                    ],
                    "features": [
                        {
                            "location": {
                                "start": {"value": 435, "modifier": "EXACT"},
                                "end": {"value": 455, "modifier": "EXACT"},
                            },
                            "type": "Transmembrane",
                            "description": "Helical",
                            "evidences": [{"evidenceCode": "ECO:0000256", "id": "Phobius", "source": "SAM"}],
                        },
                        {
                            "location": {
                                "start": {"value": 461, "modifier": "EXACT"},
                                "end": {"value": 480, "modifier": "EXACT"},
                            },
                            "type": "Transmembrane",
                            "description": "Helical",
                            "evidences": [{"evidenceCode": "ECO:0000256", "id": "Phobius", "source": "SAM"}],
                        },
                    ],
                    "extraAttributes": {
                        "countByCommentType": {"SUBCELLULAR LOCATION": 1, "CAUTION": 1},
                        "countByFeatureType": {"Transmembrane": 10, "Domain": 1, "Region": 1, "Compositional bias": 1},
                        "uniParcId": "UPI0003E7E985",
                    },
                },
                {
                    "entryAudit": {
                        "sequenceVersion": 2,
                        "firstPublicDate": dt.date(2014, 4, 16),
                        "lastAnnotationUpdateDate": dt.date(2026, 6, 10),
                        "lastSequenceUpdateDate": dt.date(2018, 12, 5),
                        "entryVersion": 58,
                    },
                    "entryType": "UniProtKB unreviewed (TrEMBL)",
                    "annotationScore": 2.0,
                    "proteinDescription": {
                        "submissionNames": [
                            {
                                "fullName": {
                                    "value": "FLVCR choline and putative heme transporter 2",
                                    "evidences": [
                                        {
                                            "evidenceCode": "ECO:0000313",
                                            "id": "ENSAMXP00000014911.2",
                                            "source": "Ensembl",
                                        }
                                    ],
                                }
                            }
                        ]
                    },
                    "uniProtKBCrossReferences": [
                        {
                            "database": "AlphaFoldDB",
                            "properties": [{"key": "Description", "value": "-"}],
                            "id": "W5L4Z9",
                        },
                        {
                            "database": "Ensembl",
                            "properties": [
                                {"key": "ProteinId", "value": "ENSAMXP00000014911.2"},
                                {"key": "GeneId", "value": "ENSAMXG00000014488.2"},
                            ],
                            "id": "ENSAMXT00000014911.2",
                        },
                    ],
                    "comments": [
                        {
                            "commentType": "SUBCELLULAR LOCATION",
                            "subcellularLocations": [
                                {
                                    "topology": {
                                        "id": "SL-9909",
                                        "value": "Multi-pass membrane protein",
                                        "evidences": [
                                            {"evidenceCode": "ECO:0000256", "id": "ARBA00004651", "source": "ARBA"}
                                        ],
                                    },
                                    "location": {
                                        "id": "SL-0039",
                                        "value": "Cell membrane",
                                        "evidences": [
                                            {"evidenceCode": "ECO:0000256", "id": "ARBA00004651", "source": "ARBA"}
                                        ],
                                    },
                                },
                                {
                                    "topology": {
                                        "id": "SL-9909",
                                        "value": "Multi-pass membrane protein",
                                        "evidences": [
                                            {"evidenceCode": "ECO:0000256", "id": "ARBA00004477", "source": "ARBA"}
                                        ],
                                    },
                                    "location": {
                                        "id": "SL-0097",
                                        "value": "Endoplasmic reticulum membrane",
                                        "evidences": [
                                            {"evidenceCode": "ECO:0000256", "id": "ARBA00004477", "source": "ARBA"}
                                        ],
                                    },
                                },
                                {
                                    "topology": {
                                        "id": "SL-9909",
                                        "value": "Multi-pass membrane protein",
                                        "evidences": [
                                            {"evidenceCode": "ECO:0000256", "id": "ARBA00004225", "source": "ARBA"}
                                        ],
                                    },
                                    "location": {
                                        "id": "SL-0171",
                                        "value": "Mitochondrion membrane",
                                        "evidences": [
                                            {"evidenceCode": "ECO:0000256", "id": "ARBA00004225", "source": "ARBA"}
                                        ],
                                    },
                                },
                            ],
                        },
                        {
                            "commentType": "CATALYTIC ACTIVITY",
                            "reaction": {
                                "reactionCrossReferences": [
                                    {"database": "Rhea", "id": "RHEA:32751"},
                                    {"database": "ChEBI", "id": "CHEBI:15354"},
                                ],
                                "name": "choline(out) = choline(in)",
                                "evidences": [{"evidenceCode": "ECO:0000256", "id": "ARBA00036811", "source": "ARBA"}],
                            },
                        },
                        {
                            "commentType": "FUNCTION",
                            "texts": [
                                {
                                    "value": "Choline uniporter that specifically mediates choline uptake at the blood-brain-barrier. Responsible for the majority of choline uptake across the blood-brain-barrier from the circulation into the brain. Choline, a nutrient critical for brain development, is a precursor of phosphatidylcholine, as well as betaine. Also mediates transport of ethanolamine. Choline and ethanolamine transport is not coupled with proton transport and is exclusively driven by the choline gradient across the plasma membrane. Also acts as a heme b transporter",
                                    "evidences": [
                                        {"evidenceCode": "ECO:0000256", "id": "ARBA00053231", "source": "ARBA"}
                                    ],
                                }
                            ],
                        },
                    ],
                    "keywords": [
                        {
                            "category": "Cellular component",
                            "name": "Cell membrane",
                            "id": "KW-1003",
                            "evidences": [{"evidenceCode": "ECO:0000256", "id": "ARBA00022475", "source": "ARBA"}],
                        },
                        {
                            "category": "Cellular component",
                            "name": "Endoplasmic reticulum",
                            "id": "KW-0256",
                            "evidences": [{"evidenceCode": "ECO:0000256", "id": "ARBA00022824", "source": "ARBA"}],
                        },
                        {
                            "category": "Cellular component",
                            "name": "Membrane",
                            "id": "KW-0472",
                            "evidences": [
                                {"evidenceCode": "ECO:0000256", "id": "ARBA00023136", "source": "ARBA"},
                                {"evidenceCode": "ECO:0000256", "id": "Phobius", "source": "SAM"},
                            ],
                        },
                        {
                            "category": "Cellular component",
                            "name": "Mitochondrion",
                            "id": "KW-0496",
                            "evidences": [{"evidenceCode": "ECO:0000256", "id": "ARBA00023128", "source": "ARBA"}],
                        },
                        {
                            "category": "Technical term",
                            "name": "Reference proteome",
                            "id": "KW-1185",
                            "evidences": [{"evidenceCode": "ECO:0000313", "id": "UP000018467", "source": "Proteomes"}],
                        },
                        {
                            "category": "Domain",
                            "name": "Transmembrane",
                            "id": "KW-0812",
                            "evidences": [
                                {"evidenceCode": "ECO:0000256", "id": "ARBA00022692", "source": "ARBA"},
                                {"evidenceCode": "ECO:0000256", "id": "Phobius", "source": "SAM"},
                            ],
                        },
                        {
                            "category": "Domain",
                            "name": "Transmembrane helix",
                            "id": "KW-1133",
                            "evidences": [
                                {"evidenceCode": "ECO:0000256", "id": "ARBA00022989", "source": "ARBA"},
                                {"evidenceCode": "ECO:0000256", "id": "Phobius", "source": "SAM"},
                            ],
                        },
                        {
                            "category": "Biological process",
                            "name": "Transport",
                            "id": "KW-0813",
                            "evidences": [{"evidenceCode": "ECO:0000256", "id": "ARBA00022448", "source": "ARBA"}],
                        },
                    ],
                    "sequence": {
                        "value": "MSACENSEDLKGQTNGPALVKSNISTSEPAAEQIECKVFSPEAPQECTTRLYKRRWAIVFLFSSYSLCNAFQWIQYGIINNIFMHFYSVSSFAIDWMSMIYMLTYIPFIFPVTWLLDKKGLRVVALVASSINCLGTWIKVASVKPHLFWVTMLGQFACSFAQVFILGMPSRIASVWFGSGEVSTACSIGVFGNQLGIAIGFLVPPILVPNVEDLDKLAHHISIMFYITAGVATLIFFLVIIVFQEKPEIPPSQAQAAMRNMSPQEYSYLASIKRLIHNKSFILLIITYGLNVGSFYAVSTLLNRMIIDHYPGEEVNAGRIGLTIVIAGMVGSLICGIWLDKSKTYKQTTLAVYFLTLVGMLIYAFTLDLGHLWVVFLTAGALGFFMTGYLPLGFEFAVELTYPESEGTSSGLLNCSAQVFGIIFTICQGKIIDYYGTLAGNIFLCIFLLIGTIMTGFIKADLRRQRANQVAETNAKKPGCQEEGLSSPLKEDKV",
                        "length": 494,
                        "molWeight": 54676,
                        "crc64": "9D5DBF17CAD5C77E",
                        "md5": "E646D99157273186F09C65F70AD4B392",
                    },
                    "organism": {
                        "taxonId": 7994,
                        "commonName": "Blind cave fish",
                        "synonyms": ["Astyanax fasciatus mexicanus"],
                        "scientificName": "Astyanax mexicanus",
                        "evidences": [
                            {"evidenceCode": "ECO:0000313", "id": "ENSAMXP00000014911.2", "source": "Ensembl"},
                            {"evidenceCode": "ECO:0000313", "id": "UP000018467", "source": "Proteomes"},
                        ],
                        "lineage": [
                            "Eukaryota",
                            "Metazoa",
                            "Chordata",
                            "Craniata",
                            "Vertebrata",
                            "Euteleostomi",
                            "Actinopterygii",
                            "Neopterygii",
                            "Teleostei",
                            "Ostariophysi",
                            "Characiformes",
                            "Characoidei",
                            "Acestrorhamphidae",
                            "Acestrorhamphinae",
                            "Astyanax",
                        ],
                    },
                    "proteinExistence": "3: Inferred from homology",
                    "uniProtkbId": "W5L4Z9_ASTMX",
                    "primaryAccession": "W5L4Z9",
                    "references": [
                        {
                            "referenceComments": [
                                {
                                    "type": "STRAIN",
                                    "value": "female",
                                    "evidences": [
                                        {"evidenceCode": "ECO:0000313", "id": "UP000018467", "source": "Proteomes"}
                                    ],
                                }
                            ],
                            "referenceNumber": 1,
                            "referencePositions": ["NUCLEOTIDE SEQUENCE [LARGE SCALE GENOMIC DNA]"],
                            "citation": {
                                "firstPage": "5307",
                                "lastPage": "5307",
                                "volume": "5",
                                "citationCrossReferences": [
                                    {"database": "PubMed", "id": "25329095"},
                                    {"database": "DOI", "id": "10.1038/ncomms6307"},
                                ],
                                "authors": [
                                    "McGaugh S.E.",
                                    "Gross J.B.",
                                    "Aken B.",
                                    "Blin M.",
                                    "Borowsky R.",
                                    "Chalopin D.",
                                    "Hinaux H.",
                                    "Jeffery W.R.",
                                    "Keene A.",
                                    "Ma L.",
                                    "Minx P.",
                                    "Murphy D.",
                                    "O'Quin K.E.",
                                    "Retaux S.",
                                    "Rohner N.",
                                    "Searle S.M.",
                                    "Stahl B.A.",
                                    "Tabin C.",
                                    "Volff J.N.",
                                    "Yoshizawa M.",
                                    "Warren W.C.",
                                ],
                                "publicationDate": "2014",
                                "title": "The cavefish genome reveals candidate genes for eye loss.",
                                "id": "25329095",
                                "journal": "Nat. Commun.",
                                "citationType": "journal article",
                            },
                            "evidences": [{"evidenceCode": "ECO:0000313", "id": "UP000018467", "source": "Proteomes"}],
                        },
                        {
                            "referenceNumber": 2,
                            "referencePositions": ["IDENTIFICATION"],
                            "citation": {
                                "publicationDate": "JAN-2026",
                                "id": "CI-20IM145UGQVF7",
                                "authoringGroup": ["Ensembl"],
                                "submissionDatabase": "UniProtKB",
                                "citationType": "submission",
                            },
                            "evidences": [
                                {"evidenceCode": "ECO:0000313", "id": "ENSAMXP00000014911.2", "source": "Ensembl"}
                            ],
                        },
                    ],
                    "features": [
                        {
                            "location": {
                                "start": {"value": 58, "modifier": "EXACT"},
                                "end": {"value": 463, "modifier": "EXACT"},
                            },
                            "type": "Domain",
                            "description": "Major facilitator superfamily (MFS) profile",
                            "evidences": [{"evidenceCode": "ECO:0000259", "id": "PS50850", "source": "PROSITE"}],
                        },
                        {
                            "location": {
                                "start": {"value": 473, "modifier": "EXACT"},
                                "end": {"value": 494, "modifier": "EXACT"},
                            },
                            "type": "Region",
                            "description": "Disordered",
                            "evidences": [{"evidenceCode": "ECO:0000256", "id": "MobiDB-lite", "source": "SAM"}],
                        },
                    ],
                    "extraAttributes": {
                        "countByCommentType": {
                            "FUNCTION": 1,
                            "CATALYTIC ACTIVITY": 3,
                            "SUBCELLULAR LOCATION": 1,
                            "SIMILARITY": 1,
                        },
                        "countByFeatureType": {"Domain": 1, "Region": 1},
                        "uniParcId": "UPI000BBDE7D1",
                    },
                },
                {
                    "entryAudit": {
                        "sequenceVersion": 1,
                        "firstPublicDate": dt.date(2014, 5, 14),
                        "lastAnnotationUpdateDate": dt.date(2026, 6, 10),
                        "lastSequenceUpdateDate": dt.date(2014, 5, 14),
                        "entryVersion": 37,
                    },
                    "entryType": "UniProtKB unreviewed (TrEMBL)",
                    "annotationScore": 4.0,
                    "proteinDescription": {
                        "alternativeNames": [
                            {
                                "fullName": {
                                    "value": "NCVP5",
                                    "evidences": [
                                        {"evidenceCode": "ECO:0000256", "id": "MF_04091", "source": "HAMAP-Rule"}
                                    ],
                                }
                            },
                            {
                                "fullName": {
                                    "value": "NS28",
                                    "evidences": [
                                        {"evidenceCode": "ECO:0000256", "id": "MF_04091", "source": "HAMAP-Rule"}
                                    ],
                                }
                            },
                        ],
                        "recommendedName": {
                            "shortNames": [
                                {
                                    "value": "NSP4",
                                    "evidences": [
                                        {"evidenceCode": "ECO:0000256", "id": "MF_04091", "source": "HAMAP-Rule"}
                                    ],
                                }
                            ],
                            "fullName": {
                                "value": "Non-structural glycoprotein 4",
                                "evidences": [
                                    {"evidenceCode": "ECO:0000256", "id": "MF_04091", "source": "HAMAP-Rule"}
                                ],
                            },
                        },
                    },
                    "uniProtKBCrossReferences": [
                        {
                            "database": "EMBL",
                            "properties": [
                                {"key": "ProteinId", "value": "AHL44730.1"},
                                {"key": "Status", "value": "-"},
                                {"key": "MoleculeType", "value": "Genomic_RNA"},
                            ],
                            "id": "KJ187597",
                        },
                        {
                            "database": "GO",
                            "properties": [
                                {"key": "GoTerm", "value": "C:extracellular region"},
                                {"key": "GoEvidenceType", "value": "IEA:UniProtKB-SubCell"},
                            ],
                            "id": "GO:0005576",
                        },
                    ],
                    "comments": [
                        {
                            "commentType": "SUBCELLULAR LOCATION",
                            "note": {
                                "texts": [
                                    {
                                        "value": "NSP4 localizes also in vesicular structures which contain autophagosomal markers and associate with viroplasms in virus-infected cells. Additionally, a soluble form of glycosylated NSP4 is secreted despite retention of its transmembrane domain",
                                        "evidences": [
                                            {"evidenceCode": "ECO:0000256", "id": "MF_04091", "source": "HAMAP-Rule"}
                                        ],
                                    }
                                ]
                            },
                            "subcellularLocations": [
                                {
                                    "topology": {
                                        "id": "SL-9907",
                                        "value": "Single-pass type III membrane protein",
                                        "evidences": [
                                            {"evidenceCode": "ECO:0000256", "id": "MF_04091", "source": "HAMAP-Rule"}
                                        ],
                                    },
                                    "location": {
                                        "id": "SL-0423",
                                        "value": "Host rough endoplasmic reticulum membrane",
                                        "evidences": [
                                            {"evidenceCode": "ECO:0000256", "id": "MF_04091", "source": "HAMAP-Rule"}
                                        ],
                                    },
                                },
                                {
                                    "topology": {
                                        "id": "SL-9907",
                                        "value": "Single-pass type III membrane protein",
                                        "evidences": [
                                            {"evidenceCode": "ECO:0000256", "id": "MF_04091", "source": "HAMAP-Rule"}
                                        ],
                                    },
                                    "location": {
                                        "id": "SL-0428",
                                        "value": "Host membrane, host caveola",
                                        "evidences": [
                                            {"evidenceCode": "ECO:0000256", "id": "MF_04091", "source": "HAMAP-Rule"}
                                        ],
                                    },
                                },
                                {
                                    "location": {
                                        "id": "SL-0243",
                                        "value": "Secreted",
                                        "evidences": [
                                            {"evidenceCode": "ECO:0000256", "id": "MF_04091", "source": "HAMAP-Rule"}
                                        ],
                                    }
                                },
                            ],
                        },
                        {
                            "commentType": "FUNCTION",
                            "texts": [
                                {
                                    "value": "Plays an essential role in the virus replication cycle by acting as a viroporin. Creates a pore in the host endoplasmic reticulum and as a consequence releases Ca(2+) in the cytoplasm of infected cell. In turn, high levels of cytoplasmic calcium trigger membrane trafficking and transport of viral ER-associated proteins to viroplasms, sites of viral genome replication and immature particle assembly",
                                    "evidences": [
                                        {"evidenceCode": "ECO:0000256", "id": "MF_04091", "source": "HAMAP-Rule"}
                                    ],
                                }
                            ],
                        },
                    ],
                    "keywords": [
                        {
                            "category": "Biological process",
                            "name": "Activation of host autophagy by virus",
                            "id": "KW-1072",
                            "evidences": [
                                {"evidenceCode": "ECO:0000256", "id": "ARBA00023050", "source": "ARBA"},
                                {"evidenceCode": "ECO:0000256", "id": "MF_04091", "source": "HAMAP-Rule"},
                            ],
                        },
                        {
                            "category": "Ligand",
                            "name": "Calcium",
                            "id": "KW-0106",
                            "evidences": [
                                {"evidenceCode": "ECO:0000256", "id": "ARBA00022837", "source": "ARBA"},
                                {"evidenceCode": "ECO:0000256", "id": "MF_04091", "source": "HAMAP-Rule"},
                            ],
                        },
                        {
                            "category": "Domain",
                            "name": "Coiled coil",
                            "id": "KW-0175",
                            "evidences": [{"evidenceCode": "ECO:0000256", "id": "Coils", "source": "SAM"}],
                        },
                        {
                            "category": "Molecular function",
                            "name": "Enterotoxin",
                            "id": "KW-0260",
                            "evidences": [
                                {"evidenceCode": "ECO:0000256", "id": "ARBA00022861", "source": "ARBA"},
                                {"evidenceCode": "ECO:0000256", "id": "MF_04091", "source": "HAMAP-Rule"},
                            ],
                        },
                        {
                            "category": "PTM",
                            "name": "Glycoprotein",
                            "id": "KW-0325",
                            "evidences": [
                                {"evidenceCode": "ECO:0000256", "id": "ARBA00023180", "source": "ARBA"},
                                {"evidenceCode": "ECO:0000256", "id": "MF_04091", "source": "HAMAP-Rule"},
                            ],
                        },
                        {
                            "category": "Cellular component",
                            "name": "Host endoplasmic reticulum",
                            "id": "KW-1038",
                            "evidences": [
                                {"evidenceCode": "ECO:0000256", "id": "ARBA00023184", "source": "ARBA"},
                                {"evidenceCode": "ECO:0000256", "id": "MF_04091", "source": "HAMAP-Rule"},
                            ],
                        },
                        {
                            "category": "Cellular component",
                            "name": "Host membrane",
                            "id": "KW-1043",
                            "evidences": [
                                {"evidenceCode": "ECO:0000256", "id": "ARBA00022870", "source": "ARBA"},
                                {"evidenceCode": "ECO:0000256", "id": "MF_04091", "source": "HAMAP-Rule"},
                            ],
                        },
                        {
                            "category": "Biological process",
                            "name": "Host-virus interaction",
                            "id": "KW-0945",
                            "evidences": [
                                {"evidenceCode": "ECO:0000256", "id": "ARBA00022581", "source": "ARBA"},
                                {"evidenceCode": "ECO:0000256", "id": "MF_04091", "source": "HAMAP-Rule"},
                            ],
                        },
                        {
                            "category": "Molecular function",
                            "name": "Ion channel",
                            "id": "KW-0407",
                            "evidences": [
                                {"evidenceCode": "ECO:0000256", "id": "ARBA00023303", "source": "ARBA"},
                                {"evidenceCode": "ECO:0000256", "id": "MF_04091", "source": "HAMAP-Rule"},
                            ],
                        },
                        {
                            "category": "Biological process",
                            "name": "Ion transport",
                            "id": "KW-0406",
                            "evidences": [
                                {"evidenceCode": "ECO:0000256", "id": "ARBA00023065", "source": "ARBA"},
                                {"evidenceCode": "ECO:0000256", "id": "MF_04091", "source": "HAMAP-Rule"},
                            ],
                        },
                        {
                            "category": "Cellular component",
                            "name": "Membrane",
                            "id": "KW-0472",
                            "evidences": [
                                {"evidenceCode": "ECO:0000256", "id": "ARBA00023136", "source": "ARBA"},
                                {"evidenceCode": "ECO:0000256", "id": "MF_04091", "source": "HAMAP-Rule"},
                            ],
                        },
                        {
                            "category": "Ligand",
                            "name": "Metal-binding",
                            "id": "KW-0479",
                            "evidences": [
                                {"evidenceCode": "ECO:0000256", "id": "ARBA00022723", "source": "ARBA"},
                                {"evidenceCode": "ECO:0000256", "id": "MF_04091", "source": "HAMAP-Rule"},
                            ],
                        },
                        {
                            "category": "Cellular component",
                            "name": "Secreted",
                            "id": "KW-0964",
                            "evidences": [
                                {"evidenceCode": "ECO:0000256", "id": "ARBA00022525", "source": "ARBA"},
                                {"evidenceCode": "ECO:0000256", "id": "MF_04091", "source": "HAMAP-Rule"},
                            ],
                        },
                        {
                            "category": "Domain",
                            "name": "Signal-anchor",
                            "id": "KW-0735",
                            "evidences": [
                                {"evidenceCode": "ECO:0000256", "id": "ARBA00022968", "source": "ARBA"},
                                {"evidenceCode": "ECO:0000256", "id": "MF_04091", "source": "HAMAP-Rule"},
                            ],
                        },
                        {
                            "category": "Molecular function",
                            "name": "Toxin",
                            "id": "KW-0800",
                            "evidences": [
                                {"evidenceCode": "ECO:0000256", "id": "ARBA00022656", "source": "ARBA"},
                                {"evidenceCode": "ECO:0000256", "id": "MF_04091", "source": "HAMAP-Rule"},
                            ],
                        },
                        {
                            "category": "Domain",
                            "name": "Transmembrane",
                            "id": "KW-0812",
                            "evidences": [
                                {"evidenceCode": "ECO:0000256", "id": "ARBA00022692", "source": "ARBA"},
                                {"evidenceCode": "ECO:0000256", "id": "MF_04091", "source": "HAMAP-Rule"},
                            ],
                        },
                        {
                            "category": "Domain",
                            "name": "Transmembrane helix",
                            "id": "KW-1133",
                            "evidences": [
                                {"evidenceCode": "ECO:0000256", "id": "ARBA00022989", "source": "ARBA"},
                                {"evidenceCode": "ECO:0000256", "id": "MF_04091", "source": "HAMAP-Rule"},
                            ],
                        },
                        {
                            "category": "Biological process",
                            "name": "Transport",
                            "id": "KW-0813",
                            "evidences": [
                                {"evidenceCode": "ECO:0000256", "id": "ARBA00022448", "source": "ARBA"},
                                {"evidenceCode": "ECO:0000256", "id": "MF_04091", "source": "HAMAP-Rule"},
                            ],
                        },
                        {
                            "category": "Molecular function",
                            "name": "Viral ion channel",
                            "id": "KW-1182",
                            "evidences": [
                                {"evidenceCode": "ECO:0000256", "id": "ARBA00023039", "source": "ARBA"},
                                {"evidenceCode": "ECO:0000256", "id": "MF_04091", "source": "HAMAP-Rule"},
                            ],
                        },
                        {
                            "category": "Biological process",
                            "name": "Virulence",
                            "id": "KW-0843",
                            "evidences": [
                                {"evidenceCode": "ECO:0000256", "id": "ARBA00023026", "source": "ARBA"},
                                {"evidenceCode": "ECO:0000256", "id": "MF_04091", "source": "HAMAP-Rule"},
                            ],
                        },
                    ],
                    "sequence": {
                        "value": "MEKLTDLNYTLSVITLMNDTLHTIMEDPGMAYFPYIASVLTVLFTLHKASIPTMKIALRTSRCSYKVIKYCIVSIFNTLLKLAGYKEQITTKDEIEKQMDRVVKEMRRQLEMIDKLTTREIEQVELLKRIHDMLVIKPVDKVDMSQEFNQIQFKTLTEWVEGENPYEPKEVTASL",
                        "length": 175,
                        "molWeight": 20457,
                        "crc64": "C336CE8F0EE54E0C",
                        "md5": "5FEED6986EFE388FAC3C63734DF453FD",
                    },
                    "organism": {
                        "taxonId": 10941,
                        "scientificName": "Human rotavirus A",
                        "evidences": [{"evidenceCode": "ECO:0000313", "id": "AHL44730.1", "source": "EMBL"}],
                        "lineage": [
                            "Viruses",
                            "Riboviria",
                            "Orthornavirae",
                            "Duplornaviricota",
                            "Resentoviricetes",
                            "Reovirales",
                            "Sedoreoviridae",
                            "Rotavirus",
                            "Rotavirus alphagastroenteritidis",
                            "Rotavirus A",
                        ],
                    },
                    "proteinExistence": "3: Inferred from homology",
                    "uniProtkbId": "W8Q983_9REOV",
                    "primaryAccession": "W8Q983",
                    "references": [
                        {
                            "referenceComments": [
                                {
                                    "type": "STRAIN",
                                    "value": "CAU12-2-51",
                                    "evidences": [
                                        {"evidenceCode": "ECO:0000313", "id": "AHL44730.1", "source": "EMBL"}
                                    ],
                                }
                            ],
                            "referenceNumber": 1,
                            "referencePositions": ["NUCLEOTIDE SEQUENCE [LARGE SCALE GENOMIC DNA]"],
                            "citation": {
                                "firstPage": "E97127",
                                "lastPage": "E97127",
                                "volume": "9",
                                "citationCrossReferences": [{"database": "PubMed", "id": "24818762"}],
                                "authors": ["Jeong S.", "Than V.T.", "Lim I.", "Kim W."],
                                "publicationDate": "2014",
                                "title": "Whole-Genome Analysis of a Rare Human Korean G3P Rotavirus Strain Suggests a Complex Evolutionary Origin Potentially Involving Reassortment Events between Feline and Bovine Rotaviruses.",
                                "id": "24818762",
                                "journal": "PLoS ONE",
                                "citationType": "journal article",
                            },
                            "evidences": [{"evidenceCode": "ECO:0000313", "id": "AHL44730.1", "source": "EMBL"}],
                        }
                    ],
                    "features": [
                        {
                            "ligand": {"name": "Ca(2+)", "id": "ChEBI:CHEBI:29108"},
                            "featureCrossReferences": [{"database": "ChEBI", "id": "CHEBI:29108"}],
                            "location": {
                                "start": {"value": 120, "modifier": "EXACT"},
                                "end": {"value": 120, "modifier": "EXACT"},
                            },
                            "type": "Binding site",
                            "description": "",
                            "evidences": [{"evidenceCode": "ECO:0000256", "id": "MF_04091", "source": "HAMAP-Rule"}],
                        },
                        {
                            "featureId": "",
                            "location": {
                                "start": {"value": 8, "modifier": "EXACT"},
                                "end": {"value": 8, "modifier": "EXACT"},
                            },
                            "type": "Glycosylation",
                            "description": "N-linked (GlcNAc...) asparagine; by host",
                            "evidences": [{"evidenceCode": "ECO:0000256", "id": "MF_04091", "source": "HAMAP-Rule"}],
                        },
                    ],
                    "extraAttributes": {
                        "countByCommentType": {
                            "FUNCTION": 2,
                            "SUBUNIT": 1,
                            "SUBCELLULAR LOCATION": 1,
                            "DOMAIN": 1,
                            "PTM": 1,
                            "SIMILARITY": 1,
                        },
                        "countByFeatureType": {
                            "Topological domain": 2,
                            "Transmembrane": 1,
                            "Coiled coil": 1,
                            "Binding site": 2,
                            "Glycosylation": 2,
                        },
                        "uniParcId": "UPI00042F2EA0",
                    },
                },
                {
                    "entryAudit": {
                        "sequenceVersion": 1,
                        "firstPublicDate": dt.date(2014, 5, 14),
                        "lastAnnotationUpdateDate": dt.date(2026, 6, 10),
                        "lastSequenceUpdateDate": dt.date(2014, 5, 14),
                        "entryVersion": 31,
                    },
                    "entryType": "UniProtKB unreviewed (TrEMBL)",
                    "annotationScore": 2.0,
                    "proteinDescription": {
                        "recommendedName": {
                            "fullName": {
                                "value": "Intermediate capsid protein VP6",
                                "evidences": [
                                    {"evidenceCode": "ECO:0000256", "id": "MF_04129", "source": "HAMAP-Rule"}
                                ],
                            }
                        }
                    },
                    "uniProtKBCrossReferences": [
                        {
                            "database": "EMBL",
                            "properties": [
                                {"key": "ProteinId", "value": "AHL44737.1"},
                                {"key": "Status", "value": "-"},
                                {"key": "MoleculeType", "value": "Genomic_RNA"},
                            ],
                            "id": "KJ187603",
                        },
                        {
                            "database": "GO",
                            "properties": [
                                {"key": "GoTerm", "value": "C:T=13 icosahedral viral capsid"},
                                {"key": "GoEvidenceType", "value": "IEA:UniProtKB-ARBA"},
                            ],
                            "id": "GO:0039621",
                        },
                    ],
                    "comments": [
                        {
                            "commentType": "SUBCELLULAR LOCATION",
                            "note": {
                                "texts": [
                                    {
                                        "value": "Component of the intermediate capsid. Also found in spherical cytoplasmic structures, called virus factories, that appear early after infection and are the site of viral replication and packaging",
                                        "evidences": [
                                            {"evidenceCode": "ECO:0000256", "id": "MF_04129", "source": "HAMAP-Rule"}
                                        ],
                                    }
                                ]
                            },
                            "subcellularLocations": [
                                {
                                    "location": {
                                        "id": "SL-0274",
                                        "value": "Virion",
                                        "evidences": [
                                            {"evidenceCode": "ECO:0000256", "id": "MF_04129", "source": "HAMAP-Rule"}
                                        ],
                                    }
                                }
                            ],
                        },
                        {
                            "commentType": "FUNCTION",
                            "texts": [
                                {
                                    "value": "Intermediate capsid protein that self assembles to form an icosahedral capsid with a T=13 symmetry, which consists of 230 trimers of VP6, with channels at each of its five-fold vertices. This capsid constitutes the middle concentric layer of the viral mature particle. The innermost VP2 capsid and the intermediate VP6 capsid remain intact following cell entry to protect the dsRNA from degradation and to prevent unfavorable antiviral responses in the host cell during all the replication cycle of the virus. Nascent transcripts are transcribed within the structural confines of this double-layered particle (DLP) and are extruded through the channels at the five-fold axes. VP6 is required for the transcription activity of the DLP",
                                    "evidences": [
                                        {"evidenceCode": "ECO:0000256", "id": "ARBA00057631", "source": "ARBA"},
                                        {"evidenceCode": "ECO:0000256", "id": "MF_04129", "source": "HAMAP-Rule"},
                                    ],
                                }
                            ],
                        },
                    ],
                    "keywords": [
                        {
                            "category": "Ligand",
                            "name": "Calcium",
                            "id": "KW-0106",
                            "evidences": [
                                {"evidenceCode": "ECO:0000256", "id": "ARBA00022837", "source": "ARBA"},
                                {"evidenceCode": "ECO:0000256", "id": "MF_04129", "source": "HAMAP-Rule"},
                            ],
                        },
                        {
                            "category": "Cellular component",
                            "name": "Capsid protein",
                            "id": "KW-0167",
                            "evidences": [
                                {"evidenceCode": "ECO:0000256", "id": "ARBA00022561", "source": "ARBA"},
                                {"evidenceCode": "ECO:0000256", "id": "MF_04129", "source": "HAMAP-Rule"},
                            ],
                        },
                        {
                            "category": "Cellular component",
                            "name": "Intermediate capsid protein",
                            "id": "KW-1154",
                            "evidences": [
                                {"evidenceCode": "ECO:0000256", "id": "ARBA00022493", "source": "ARBA"},
                                {"evidenceCode": "ECO:0000256", "id": "MF_04129", "source": "HAMAP-Rule"},
                            ],
                        },
                        {
                            "category": "Ligand",
                            "name": "Metal-binding",
                            "id": "KW-0479",
                            "evidences": [
                                {"evidenceCode": "ECO:0000256", "id": "ARBA00022723", "source": "ARBA"},
                                {"evidenceCode": "ECO:0000256", "id": "MF_04129", "source": "HAMAP-Rule"},
                            ],
                        },
                        {
                            "category": "PTM",
                            "name": "Ubl conjugation",
                            "id": "KW-0832",
                            "evidences": [
                                {"evidenceCode": "ECO:0000256", "id": "ARBA00022843", "source": "ARBA"},
                                {"evidenceCode": "ECO:0000256", "id": "MF_04129", "source": "HAMAP-Rule"},
                            ],
                        },
                        {
                            "category": "Cellular component",
                            "name": "Virion",
                            "id": "KW-0946",
                            "evidences": [
                                {"evidenceCode": "ECO:0000256", "id": "ARBA00022844", "source": "ARBA"},
                                {"evidenceCode": "ECO:0000256", "id": "MF_04129", "source": "HAMAP-Rule"},
                            ],
                        },
                        {
                            "category": "Ligand",
                            "name": "Zinc",
                            "id": "KW-0862",
                            "evidences": [
                                {"evidenceCode": "ECO:0000256", "id": "ARBA00022833", "source": "ARBA"},
                                {"evidenceCode": "ECO:0000256", "id": "MF_04129", "source": "HAMAP-Rule"},
                            ],
                        },
                    ],
                    "sequence": {
                        "value": "MDVLYSLSKTLKDARDKIVEGTLYSNVSDLIQQFNQMIITMNGNEFQTGGIGNLPVRNWNFDFGLLGTTLLNLDANYVETARNTIDYFVDFVDNVCMDEMVRESQRNGIAPQSDSLRKLSGIKFKRINFDNSSEYIENWNLQNRRQRTGFTFHKPNIFPYSASFTLNRSQPAHDNLMGTMWLNAGSEIQVAGFDYSCAINAPANIQQFEHIVQLRRVLTTATITLLPDAERFSFPRVINSADGATTWYFNPVILRPNNVEVEFLLNGQIINTYQARFGTIIARNFDTIRLSFQLMRPPNMTPAVAALFPNAQPFEHHATVGLTLRIESAVCESVLADASETMLANVTSVRQEYAIPVGPVFPPGMNWTDLITNYSPSREDNLQRVFTVASIRSMLIK",
                        "length": 397,
                        "molWeight": 44897,
                        "crc64": "1AC9A23DA62FBEC0",
                        "md5": "74A8486A6D109C92A854B58EFBEB03A4",
                    },
                    "organism": {
                        "taxonId": 10941,
                        "scientificName": "Human rotavirus A",
                        "evidences": [{"evidenceCode": "ECO:0000313", "id": "AHL44737.1", "source": "EMBL"}],
                        "lineage": [
                            "Viruses",
                            "Riboviria",
                            "Orthornavirae",
                            "Duplornaviricota",
                            "Resentoviricetes",
                            "Reovirales",
                            "Sedoreoviridae",
                            "Rotavirus",
                            "Rotavirus alphagastroenteritidis",
                            "Rotavirus A",
                        ],
                    },
                    "proteinExistence": "3: Inferred from homology",
                    "uniProtkbId": "W8R3F3_9REOV",
                    "primaryAccession": "W8R3F3",
                    "references": [
                        {
                            "referenceComments": [
                                {
                                    "type": "STRAIN",
                                    "value": "CAU12-2-51",
                                    "evidences": [
                                        {"evidenceCode": "ECO:0000313", "id": "AHL44737.1", "source": "EMBL"}
                                    ],
                                }
                            ],
                            "referenceNumber": 1,
                            "referencePositions": ["NUCLEOTIDE SEQUENCE [LARGE SCALE GENOMIC DNA]"],
                            "citation": {
                                "firstPage": "E97127",
                                "lastPage": "E97127",
                                "volume": "9",
                                "citationCrossReferences": [{"database": "PubMed", "id": "24818762"}],
                                "authors": ["Jeong S.", "Than V.T.", "Lim I.", "Kim W."],
                                "publicationDate": "2014",
                                "title": "Whole-Genome Analysis of a Rare Human Korean G3P Rotavirus Strain Suggests a Complex Evolutionary Origin Potentially Involving Reassortment Events between Feline and Bovine Rotaviruses.",
                                "id": "24818762",
                                "journal": "PLoS ONE",
                                "citationType": "journal article",
                            },
                            "evidences": [{"evidenceCode": "ECO:0000313", "id": "AHL44737.1", "source": "EMBL"}],
                        }
                    ],
                    "features": [
                        {
                            "ligand": {
                                "note": "ligand shared between all trimeric partners",
                                "name": "Zn(2+)",
                                "id": "ChEBI:CHEBI:29105",
                            },
                            "featureCrossReferences": [{"database": "ChEBI", "id": "CHEBI:29105"}],
                            "location": {
                                "start": {"value": 153, "modifier": "EXACT"},
                                "end": {"value": 153, "modifier": "EXACT"},
                            },
                            "type": "Binding site",
                            "description": "",
                            "evidences": [{"evidenceCode": "ECO:0000256", "id": "MF_04129", "source": "HAMAP-Rule"}],
                        },
                        {
                            "location": {
                                "start": {"value": 62, "modifier": "EXACT"},
                                "end": {"value": 73, "modifier": "EXACT"},
                            },
                            "type": "Region",
                            "description": "Interaction with the inner capsid protein VP2",
                            "evidences": [{"evidenceCode": "ECO:0000256", "id": "MF_04129", "source": "HAMAP-Rule"}],
                        },
                    ],
                    "extraAttributes": {
                        "countByCommentType": {
                            "FUNCTION": 1,
                            "SUBUNIT": 1,
                            "SUBCELLULAR LOCATION": 1,
                            "PTM": 2,
                            "MISCELLANEOUS": 1,
                            "SIMILARITY": 1,
                        },
                        "countByFeatureType": {"Region": 1, "Binding site": 3},
                        "uniParcId": "UPI00042F181F",
                    },
                },
                {
                    "entryAudit": {
                        "sequenceVersion": 1,
                        "firstPublicDate": dt.date(2014, 5, 14),
                        "lastAnnotationUpdateDate": dt.date(2026, 6, 10),
                        "lastSequenceUpdateDate": dt.date(2014, 5, 14),
                        "entryVersion": 50,
                    },
                    "entryType": "UniProtKB unreviewed (TrEMBL)",
                    "annotationScore": 3.0,
                    "proteinDescription": {
                        "recommendedName": {
                            "fullName": {
                                "value": "Outer capsid glycoprotein VP7",
                                "evidences": [
                                    {"evidenceCode": "ECO:0000256", "id": "MF_04130", "source": "HAMAP-Rule"},
                                    {"evidenceCode": "ECO:0000256", "id": "RU363022", "source": "RuleBase"},
                                ],
                            }
                        }
                    },
                    "uniProtKBCrossReferences": [
                        {
                            "database": "EMBL",
                            "properties": [
                                {"key": "ProteinId", "value": "AHL44738.1"},
                                {"key": "Status", "value": "-"},
                                {"key": "MoleculeType", "value": "Genomic_RNA"},
                            ],
                            "id": "KJ187604",
                        },
                        {
                            "database": "GO",
                            "properties": [
                                {"key": "GoTerm", "value": "C:host cell endoplasmic reticulum lumen"},
                                {"key": "GoEvidenceType", "value": "IEA:UniProtKB-SubCell"},
                            ],
                            "id": "GO:0044166",
                        },
                    ],
                    "comments": [
                        {
                            "commentType": "SUBCELLULAR LOCATION",
                            "note": {
                                "texts": [
                                    {
                                        "value": "The outer layer contains 780 copies of VP7, grouped as 260 trimers. Immature double-layered particles assembled in the cytoplasm bud across the membrane of the endoplasmic reticulum, acquiring during this process a transient lipid membrane that is modified with the ER resident viral glycoproteins NSP4 and VP7; these enveloped particles also contain VP4. As the particles move towards the interior of the ER cisternae, the transient lipid membrane and the non-structural protein NSP4 are lost, while the virus surface proteins VP4 and VP7 rearrange to form the outermost virus protein layer, yielding mature infectious triple-layered particles",
                                        "evidences": [
                                            {"evidenceCode": "ECO:0000256", "id": "MF_04130", "source": "HAMAP-Rule"}
                                        ],
                                    }
                                ]
                            },
                            "subcellularLocations": [
                                {
                                    "location": {
                                        "id": "SL-0389",
                                        "value": "Host endoplasmic reticulum lumen",
                                        "evidences": [
                                            {"evidenceCode": "ECO:0000256", "id": "MF_04130", "source": "HAMAP-Rule"},
                                            {"evidenceCode": "ECO:0000256", "id": "RU363022", "source": "RuleBase"},
                                        ],
                                    }
                                },
                                {
                                    "location": {
                                        "id": "SL-0274",
                                        "value": "Virion",
                                        "evidences": [
                                            {"evidenceCode": "ECO:0000256", "id": "MF_04130", "source": "HAMAP-Rule"}
                                        ],
                                    }
                                },
                            ],
                        },
                        {
                            "commentType": "FUNCTION",
                            "texts": [
                                {
                                    "value": "Calcium-binding protein that interacts with rotavirus cell receptors once the initial attachment by VP4 has been achieved. Rotavirus attachment and entry into the host cell probably involves multiple sequential contacts between the outer capsid proteins VP4 and VP7, and the cell receptors. Following entry into the host cell, low intracellular or intravesicular Ca(2+) concentration probably causes the calcium-stabilized VP7 trimers to dissociate from the virion. This step is probably necessary for the membrane-disrupting entry step and the release of VP4, which is locked onto the virion by VP7",
                                    "evidences": [
                                        {"evidenceCode": "ECO:0000256", "id": "ARBA00059356", "source": "ARBA"},
                                        {"evidenceCode": "ECO:0000256", "id": "MF_04130", "source": "HAMAP-Rule"},
                                    ],
                                }
                            ],
                        },
                    ],
                    "keywords": [
                        {
                            "category": "Ligand",
                            "name": "Calcium",
                            "id": "KW-0106",
                            "evidences": [
                                {"evidenceCode": "ECO:0000256", "id": "ARBA00022837", "source": "ARBA"},
                                {"evidenceCode": "ECO:0000256", "id": "MF_04130", "source": "HAMAP-Rule"},
                            ],
                        },
                        {
                            "category": "Cellular component",
                            "name": "Capsid protein",
                            "id": "KW-0167",
                            "evidences": [
                                {"evidenceCode": "ECO:0000256", "id": "ARBA00022561", "source": "ARBA"},
                                {"evidenceCode": "ECO:0000256", "id": "MF_04130", "source": "HAMAP-Rule"},
                            ],
                        },
                        {
                            "category": "PTM",
                            "name": "Disulfide bond",
                            "id": "KW-1015",
                            "evidences": [
                                {"evidenceCode": "ECO:0000256", "id": "ARBA00023157", "source": "ARBA"},
                                {"evidenceCode": "ECO:0000256", "id": "MF_04130", "source": "HAMAP-Rule"},
                            ],
                        },
                        {
                            "category": "PTM",
                            "name": "Glycoprotein",
                            "id": "KW-0325",
                            "evidences": [
                                {"evidenceCode": "ECO:0000256", "id": "ARBA00023180", "source": "ARBA"},
                                {"evidenceCode": "ECO:0000256", "id": "MF_04130", "source": "HAMAP-Rule"},
                            ],
                        },
                        {
                            "category": "Cellular component",
                            "name": "Host endoplasmic reticulum",
                            "id": "KW-1038",
                            "evidences": [
                                {"evidenceCode": "ECO:0000256", "id": "ARBA00023184", "source": "ARBA"},
                                {"evidenceCode": "ECO:0000256", "id": "MF_04130", "source": "HAMAP-Rule"},
                            ],
                        },
                        {
                            "category": "Biological process",
                            "name": "Host-virus interaction",
                            "id": "KW-0945",
                            "evidences": [
                                {"evidenceCode": "ECO:0000256", "id": "ARBA00022581", "source": "ARBA"},
                                {"evidenceCode": "ECO:0000256", "id": "MF_04130", "source": "HAMAP-Rule"},
                            ],
                        },
                        {
                            "category": "Cellular component",
                            "name": "Membrane",
                            "id": "KW-0472",
                            "evidences": [{"evidenceCode": "ECO:0000256", "id": "Phobius", "source": "SAM"}],
                        },
                        {
                            "category": "Ligand",
                            "name": "Metal-binding",
                            "id": "KW-0479",
                            "evidences": [
                                {"evidenceCode": "ECO:0000256", "id": "ARBA00022723", "source": "ARBA"},
                                {"evidenceCode": "ECO:0000256", "id": "MF_04130", "source": "HAMAP-Rule"},
                            ],
                        },
                        {
                            "category": "Cellular component",
                            "name": "Outer capsid protein",
                            "id": "KW-1152",
                            "evidences": [
                                {"evidenceCode": "ECO:0000256", "id": "ARBA00022770", "source": "ARBA"},
                                {"evidenceCode": "ECO:0000256", "id": "MF_04130", "source": "HAMAP-Rule"},
                            ],
                        },
                        {
                            "category": "Domain",
                            "name": "Signal",
                            "id": "KW-0732",
                            "evidences": [
                                {"evidenceCode": "ECO:0000256", "id": "ARBA00022729", "source": "ARBA"},
                                {"evidenceCode": "ECO:0000256", "id": "MF_04131", "source": "HAMAP-Rule"},
                            ],
                        },
                        {
                            "category": "Cellular component",
                            "name": "T=13 icosahedral capsid protein",
                            "id": "KW-1146",
                            "evidences": [
                                {"evidenceCode": "ECO:0000256", "id": "ARBA00022708", "source": "ARBA"},
                                {"evidenceCode": "ECO:0000256", "id": "MF_04130", "source": "HAMAP-Rule"},
                            ],
                        },
                        {
                            "category": "Domain",
                            "name": "Transmembrane",
                            "id": "KW-0812",
                            "evidences": [{"evidenceCode": "ECO:0000256", "id": "Phobius", "source": "SAM"}],
                        },
                        {
                            "category": "Domain",
                            "name": "Transmembrane helix",
                            "id": "KW-1133",
                            "evidences": [{"evidenceCode": "ECO:0000256", "id": "Phobius", "source": "SAM"}],
                        },
                        {
                            "category": "Cellular component",
                            "name": "Virion",
                            "id": "KW-0946",
                            "evidences": [
                                {"evidenceCode": "ECO:0000256", "id": "ARBA00022844", "source": "ARBA"},
                                {"evidenceCode": "ECO:0000256", "id": "MF_04130", "source": "HAMAP-Rule"},
                            ],
                        },
                    ],
                    "sequence": {
                        "value": "MYGIEYTTVLTFLISVILLNYALKSLTRIMDFIIYRFLLIVVVLSPFLNAQNYGINLPITGSIDTPYTNSTQEEMFLTSTLCLYYPTEAATEINDNSWKDTLSQLFLTKGWPTGSVYFKDYADIASFSIDPQLYCDYNLVLMKYDAALQLDMSELADLILNEWLCNPMDITLYYYQQTDEANKWISMGSSCTIKVCPLNVQTLGIGCLTTDTSTFEEIATAEKLVITDVVDGVNHKLNVTTNTCTIRNCKKLGPRENVAVIQVGGSNVLDITADPTTAPQTERMMRVNWKKWWQVFYTIVDYVNQIVQAMSKRSRSLNSAAFYYRV",
                        "length": 326,
                        "molWeight": 37073,
                        "crc64": "BE3B85417F66327D",
                        "md5": "D5F596F60A5D582F6C2D226E70983AB9",
                    },
                    "organism": {
                        "taxonId": 10941,
                        "scientificName": "Human rotavirus A",
                        "evidences": [{"evidenceCode": "ECO:0000313", "id": "AHL44738.1", "source": "EMBL"}],
                        "lineage": [
                            "Viruses",
                            "Riboviria",
                            "Orthornavirae",
                            "Duplornaviricota",
                            "Resentoviricetes",
                            "Reovirales",
                            "Sedoreoviridae",
                            "Rotavirus",
                            "Rotavirus alphagastroenteritidis",
                            "Rotavirus A",
                        ],
                    },
                    "proteinExistence": "3: Inferred from homology",
                    "uniProtkbId": "W8QKB9_9REOV",
                    "primaryAccession": "W8QKB9",
                    "references": [
                        {
                            "referenceComments": [
                                {
                                    "type": "STRAIN",
                                    "value": "CAU12-2-51",
                                    "evidences": [
                                        {"evidenceCode": "ECO:0000313", "id": "AHL44738.1", "source": "EMBL"}
                                    ],
                                }
                            ],
                            "referenceNumber": 1,
                            "referencePositions": ["NUCLEOTIDE SEQUENCE [LARGE SCALE GENOMIC DNA]"],
                            "citation": {
                                "firstPage": "E97127",
                                "lastPage": "E97127",
                                "volume": "9",
                                "citationCrossReferences": [{"database": "PubMed", "id": "24818762"}],
                                "authors": ["Jeong S.", "Than V.T.", "Lim I.", "Kim W."],
                                "publicationDate": "2014",
                                "title": "Whole-Genome Analysis of a Rare Human Korean G3P Rotavirus Strain Suggests a Complex Evolutionary Origin Potentially Involving Reassortment Events between Feline and Bovine Rotaviruses.",
                                "id": "24818762",
                                "journal": "PLoS ONE",
                                "citationType": "journal article",
                            },
                            "evidences": [{"evidenceCode": "ECO:0000313", "id": "AHL44738.1", "source": "EMBL"}],
                        }
                    ],
                    "features": [
                        {
                            "ligand": {"name": "Ca(2+)", "id": "ChEBI:CHEBI:29108", "label": "1"},
                            "featureCrossReferences": [{"database": "ChEBI", "id": "CHEBI:29108"}],
                            "location": {
                                "start": {"value": 95, "modifier": "EXACT"},
                                "end": {"value": 95, "modifier": "EXACT"},
                            },
                            "type": "Binding site",
                            "description": "",
                            "evidences": [{"evidenceCode": "ECO:0000256", "id": "MF_04131", "source": "HAMAP-Rule"}],
                        },
                        {
                            "featureId": "PRO_5023428870",
                            "location": {
                                "start": {"value": 51, "modifier": "EXACT"},
                                "end": {"value": 326, "modifier": "EXACT"},
                            },
                            "type": "Chain",
                            "description": "Outer capsid glycoprotein VP7",
                            "evidences": [{"evidenceCode": "ECO:0000256", "id": "MF_04131", "source": "HAMAP-Rule"}],
                        },
                    ],
                    "extraAttributes": {
                        "countByCommentType": {
                            "FUNCTION": 2,
                            "SUBUNIT": 2,
                            "SUBCELLULAR LOCATION": 1,
                            "PTM": 2,
                            "MISCELLANEOUS": 2,
                            "SIMILARITY": 1,
                            "CAUTION": 1,
                        },
                        "countByFeatureType": {
                            "Chain": 1,
                            "Transmembrane": 2,
                            "Region": 2,
                            "Binding site": 9,
                            "Disulfide bond": 4,
                        },
                        "uniParcId": "UPI00042E6A3F",
                    },
                },
                {
                    "entryAudit": {
                        "sequenceVersion": 1,
                        "firstPublicDate": dt.date(2014, 5, 14),
                        "lastAnnotationUpdateDate": dt.date(2026, 6, 10),
                        "lastSequenceUpdateDate": dt.date(2014, 5, 14),
                        "entryVersion": 33,
                    },
                    "entryType": "UniProtKB unreviewed (TrEMBL)",
                    "annotationScore": 3.0,
                    "proteinDescription": {
                        "alternativeNames": [
                            {
                                "fullName": {
                                    "value": "NS26",
                                    "evidences": [
                                        {"evidenceCode": "ECO:0000256", "id": "MF_04092", "source": "HAMAP-Rule"}
                                    ],
                                }
                            }
                        ],
                        "recommendedName": {
                            "shortNames": [
                                {
                                    "value": "NSP5",
                                    "evidences": [
                                        {"evidenceCode": "ECO:0000256", "id": "MF_04092", "source": "HAMAP-Rule"},
                                        {"evidenceCode": "ECO:0000256", "id": "PIRNR004006", "source": "PIRNR"},
                                    ],
                                }
                            ],
                            "fullName": {
                                "value": "Non-structural protein 5",
                                "evidences": [
                                    {"evidenceCode": "ECO:0000256", "id": "MF_04092", "source": "HAMAP-Rule"},
                                    {"evidenceCode": "ECO:0000256", "id": "PIRNR004006", "source": "PIRNR"},
                                ],
                            },
                        },
                    },
                    "uniProtKBCrossReferences": [
                        {
                            "database": "EMBL",
                            "properties": [
                                {"key": "ProteinId", "value": "AHL44731.1"},
                                {"key": "Status", "value": "-"},
                                {"key": "MoleculeType", "value": "Genomic_RNA"},
                            ],
                            "id": "KJ187598",
                        },
                        {
                            "database": "GO",
                            "properties": [
                                {"key": "GoTerm", "value": "C:host cell cytoplasm"},
                                {"key": "GoEvidenceType", "value": "IEA:UniProtKB-SubCell"},
                            ],
                            "id": "GO:0030430",
                        },
                    ],
                    "comments": [
                        {
                            "commentType": "SUBCELLULAR LOCATION",
                            "note": {
                                "texts": [
                                    {
                                        "value": "Found in spherical cytoplasmic structures, called virus factories, that appear early after infection and are the site of viral replication and packaging",
                                        "evidences": [
                                            {"evidenceCode": "ECO:0000256", "id": "MF_04092", "source": "HAMAP-Rule"},
                                            {"evidenceCode": "ECO:0000256", "id": "PIRNR004006", "source": "PIRNR"},
                                        ],
                                    }
                                ]
                            },
                            "subcellularLocations": [
                                {
                                    "location": {
                                        "id": "SL-0381",
                                        "value": "Host cytoplasm",
                                        "evidences": [
                                            {"evidenceCode": "ECO:0000256", "id": "MF_04092", "source": "HAMAP-Rule"},
                                            {"evidenceCode": "ECO:0000256", "id": "PIRNR004006", "source": "PIRNR"},
                                        ],
                                    }
                                }
                            ],
                        },
                        {
                            "commentType": "COFACTOR",
                            "cofactors": [
                                {
                                    "cofactorCrossReference": {"database": "ChEBI", "id": "CHEBI:18420"},
                                    "name": "Mg(2+)",
                                    "evidences": [
                                        {"evidenceCode": "ECO:0000256", "id": "MF_04092", "source": "HAMAP-Rule"}
                                    ],
                                }
                            ],
                        },
                        {
                            "commentType": "FUNCTION",
                            "texts": [
                                {
                                    "value": "Plays an essential role in the viral genome replication. Participates, together with NSP2, in the formation of viral factories (viroplasms) which are large inclusions in the host cytoplasm where replication intermediates are assembled and viral RNA replication takes place. Orchestrates the recruitment of viroplasmic proteins such as capsid proteins to these factories. Participates in the selective exclusion of host proteins from stress granules (SG) and P bodies (PB). Participates also in the sequestration of these remodeled organelles in viral factories",
                                    "evidences": [
                                        {"evidenceCode": "ECO:0000256", "id": "MF_04092", "source": "HAMAP-Rule"}
                                    ],
                                }
                            ],
                        },
                    ],
                    "keywords": [
                        {
                            "category": "PTM",
                            "name": "Glycoprotein",
                            "id": "KW-0325",
                            "evidences": [
                                {"evidenceCode": "ECO:0000256", "id": "ARBA00023180", "source": "ARBA"},
                                {"evidenceCode": "ECO:0000256", "id": "MF_04092", "source": "HAMAP-Rule"},
                            ],
                        },
                        {
                            "category": "Cellular component",
                            "name": "Host cytoplasm",
                            "id": "KW-1035",
                            "evidences": [
                                {"evidenceCode": "ECO:0000256", "id": "ARBA00023200", "source": "ARBA"},
                                {"evidenceCode": "ECO:0000256", "id": "MF_04092", "source": "HAMAP-Rule"},
                            ],
                        },
                        {
                            "category": "Ligand",
                            "name": "Magnesium",
                            "id": "KW-0460",
                            "evidences": [
                                {"evidenceCode": "ECO:0000256", "id": "ARBA00022842", "source": "ARBA"},
                                {"evidenceCode": "ECO:0000256", "id": "MF_04092", "source": "HAMAP-Rule"},
                            ],
                        },
                        {
                            "category": "Ligand",
                            "name": "Metal-binding",
                            "id": "KW-0479",
                            "evidences": [{"evidenceCode": "ECO:0000256", "id": "MF_04092", "source": "HAMAP-Rule"}],
                        },
                        {
                            "category": "Ligand",
                            "name": "Nucleotide-binding",
                            "id": "KW-0547",
                            "evidences": [
                                {"evidenceCode": "ECO:0000256", "id": "ARBA00022741", "source": "ARBA"},
                                {"evidenceCode": "ECO:0000256", "id": "MF_04092", "source": "HAMAP-Rule"},
                            ],
                        },
                        {
                            "category": "PTM",
                            "name": "Phosphoprotein",
                            "id": "KW-0597",
                            "evidences": [{"evidenceCode": "ECO:0000256", "id": "MF_04092", "source": "HAMAP-Rule"}],
                        },
                        {
                            "category": "Molecular function",
                            "name": "RNA-binding",
                            "id": "KW-0694",
                            "evidences": [
                                {"evidenceCode": "ECO:0000256", "id": "ARBA00022884", "source": "ARBA"},
                                {"evidenceCode": "ECO:0000256", "id": "MF_04092", "source": "HAMAP-Rule"},
                            ],
                        },
                    ],
                    "sequence": {
                        "value": "MSLSIDVTSLPSISSSIYKNESSSTTSTLSGKSIGRSEQYISPDAEAFGKYMLSKSPEDIGPSDSASNDPLTSFSIRSNAVKTNADASVSMDSSTQSRPSSNVGCDQVDFSFNKGIKMNTNLDSSISIATFSKKEKSKNDHKSRKHYPKVEAESDSDDYVLDDSDSDDGKCKNCKYKRKYFALRVRMKQVAMQLIEDL",
                        "length": 198,
                        "molWeight": 21726,
                        "crc64": "27C0104400E9CE41",
                        "md5": "F11A74C9F145ED70EB6CD8BCAE6D3989",
                    },
                    "organism": {
                        "taxonId": 10941,
                        "scientificName": "Human rotavirus A",
                        "evidences": [{"evidenceCode": "ECO:0000313", "id": "AHL44731.1", "source": "EMBL"}],
                        "lineage": [
                            "Viruses",
                            "Riboviria",
                            "Orthornavirae",
                            "Duplornaviricota",
                            "Resentoviricetes",
                            "Reovirales",
                            "Sedoreoviridae",
                            "Rotavirus",
                            "Rotavirus alphagastroenteritidis",
                            "Rotavirus A",
                        ],
                    },
                    "proteinExistence": "3: Inferred from homology",
                    "uniProtkbId": "W8Q8A1_9REOV",
                    "primaryAccession": "W8Q8A1",
                    "references": [
                        {
                            "referenceComments": [
                                {
                                    "type": "STRAIN",
                                    "value": "CAU12-2-51",
                                    "evidences": [
                                        {"evidenceCode": "ECO:0000313", "id": "AHL44731.1", "source": "EMBL"}
                                    ],
                                }
                            ],
                            "referenceNumber": 1,
                            "referencePositions": ["NUCLEOTIDE SEQUENCE [LARGE SCALE GENOMIC DNA]"],
                            "citation": {
                                "firstPage": "E97127",
                                "lastPage": "E97127",
                                "volume": "9",
                                "citationCrossReferences": [{"database": "PubMed", "id": "24818762"}],
                                "authors": ["Jeong S.", "Than V.T.", "Lim I.", "Kim W."],
                                "publicationDate": "2014",
                                "title": "Whole-Genome Analysis of a Rare Human Korean G3P Rotavirus Strain Suggests a Complex Evolutionary Origin Potentially Involving Reassortment Events between Feline and Bovine Rotaviruses.",
                                "id": "24818762",
                                "journal": "PLoS ONE",
                                "citationType": "journal article",
                            },
                            "evidences": [{"evidenceCode": "ECO:0000313", "id": "AHL44731.1", "source": "EMBL"}],
                        }
                    ],
                    "features": [
                        {
                            "ligand": {"name": "Mg(2+)", "id": "ChEBI:CHEBI:18420"},
                            "featureCrossReferences": [{"database": "ChEBI", "id": "CHEBI:18420"}],
                            "location": {
                                "start": {"value": 92, "modifier": "EXACT"},
                                "end": {"value": 92, "modifier": "EXACT"},
                            },
                            "type": "Binding site",
                            "description": "",
                            "evidences": [{"evidenceCode": "ECO:0000256", "id": "MF_04092", "source": "HAMAP-Rule"}],
                        },
                        {
                            "location": {
                                "start": {"value": 16, "modifier": "EXACT"},
                                "end": {"value": 37, "modifier": "EXACT"},
                            },
                            "type": "Region",
                            "description": "Disordered",
                            "evidences": [{"evidenceCode": "ECO:0000256", "id": "MobiDB-lite", "source": "SAM"}],
                        },
                    ],
                    "extraAttributes": {
                        "countByCommentType": {
                            "FUNCTION": 1,
                            "COFACTOR": 1,
                            "SUBUNIT": 1,
                            "SUBCELLULAR LOCATION": 1,
                            "PTM": 2,
                            "SIMILARITY": 1,
                        },
                        "countByFeatureType": {
                            "Region": 4,
                            "Compositional bias": 2,
                            "Binding site": 1,
                            "Modified residue": 5,
                        },
                        "uniParcId": "UPI00042E2A3D",
                    },
                },
                {
                    "entryAudit": {
                        "sequenceVersion": 1,
                        "firstPublicDate": dt.date(2018, 10, 10),
                        "lastAnnotationUpdateDate": dt.date(2026, 9, 2),
                        "lastSequenceUpdateDate": dt.date(2018, 10, 10),
                        "entryVersion": 27,
                    },
                    "entryType": "UniProtKB unreviewed (TrEMBL)",
                    "annotationScore": 2.0,
                    "proteinDescription": {
                        "submissionNames": [
                            {
                                "fullName": {
                                    "value": "Signaling lymphocyte activation molecule",
                                    "evidences": [
                                        {"evidenceCode": "ECO:0000313", "id": "BAN42597.1", "source": "EMBL"}
                                    ],
                                }
                            }
                        ]
                    },
                    "uniProtKBCrossReferences": [
                        {
                            "database": "EMBL",
                            "properties": [
                                {"key": "ProteinId", "value": "BAN42597.1"},
                                {"key": "Status", "value": "-"},
                                {"key": "MoleculeType", "value": "mRNA"},
                            ],
                            "id": "AB771742",
                        },
                        {
                            "database": "RefSeq",
                            "properties": [{"key": "NucleotideSequenceId", "value": "NM_001278826.1"}],
                            "id": "NP_001265755.1",
                        },
                    ],
                    "genes": [
                        {
                            "geneName": {
                                "value": "SLAM",
                                "evidences": [{"evidenceCode": "ECO:0000313", "id": "BAN42597.1", "source": "EMBL"}],
                            }
                        }
                    ],
                    "comments": [
                        {
                            "commentType": "SUBCELLULAR LOCATION",
                            "subcellularLocations": [
                                {
                                    "location": {
                                        "id": "SL-0162",
                                        "value": "Membrane",
                                        "evidences": [
                                            {"evidenceCode": "ECO:0000256", "id": "ARBA00004370", "source": "ARBA"}
                                        ],
                                    }
                                }
                            ],
                        },
                        {
                            "commentType": "CAUTION",
                            "texts": [
                                {
                                    "value": "Lacks conserved residue(s) required for the propagation of feature annotation",
                                    "evidences": [
                                        {"evidenceCode": "ECO:0000256", "id": "PRU00114", "source": "PROSITE-ProRule"}
                                    ],
                                }
                            ],
                        },
                    ],
                    "keywords": [
                        {
                            "category": "PTM",
                            "name": "Glycoprotein",
                            "id": "KW-0325",
                            "evidences": [{"evidenceCode": "ECO:0000256", "id": "ARBA00023180", "source": "ARBA"}],
                        },
                        {
                            "category": "Domain",
                            "name": "Immunoglobulin domain",
                            "id": "KW-0393",
                            "evidences": [
                                {"evidenceCode": "ECO:0000256", "id": "PRU00114", "source": "PROSITE-ProRule"}
                            ],
                        },
                        {
                            "category": "Cellular component",
                            "name": "Membrane",
                            "id": "KW-0472",
                            "evidences": [
                                {"evidenceCode": "ECO:0000256", "id": "ARBA00023136", "source": "ARBA"},
                                {"evidenceCode": "ECO:0000256", "id": "Phobius", "source": "SAM"},
                            ],
                        },
                        {
                            "category": "Domain",
                            "name": "Signal",
                            "id": "KW-0732",
                            "evidences": [
                                {"evidenceCode": "ECO:0000256", "id": "ARBA00022729", "source": "ARBA"},
                                {"evidenceCode": "ECO:0000256", "id": "SignalP", "source": "SAM"},
                            ],
                        },
                        {
                            "category": "Domain",
                            "name": "Transmembrane",
                            "id": "KW-0812",
                            "evidences": [{"evidenceCode": "ECO:0000256", "id": "Phobius", "source": "SAM"}],
                        },
                        {
                            "category": "Domain",
                            "name": "Transmembrane helix",
                            "id": "KW-1133",
                            "evidences": [{"evidenceCode": "ECO:0000256", "id": "Phobius", "source": "SAM"}],
                        },
                    ],
                    "sequence": {
                        "value": "MDLKGLLSLNFLLFLSLAFELSCGTGESLMTCQEVTEQLGRNLLLPLASEGISKSMNKSIHILVTKSESPQKNVKTKIVSLSLPERASPRFLENGYKFHPENLKLEILQSKKENEGWYFTTLEENFSVRHFCLQLKLFEQVSTPEIKVLNWTQENGNCSLTLACEVEKGDHVAYSWREETGADPPISANSSHLHLSLGPQHVHNVYVCTVSNPISNHSQTFTPGSVCMPDPPELRPWGLYVGLSSGAVIGVILTLKVAVLLLRRRGKANHYQPTTEAKSLTIYAQVQKSGSIQKKPDAPSAQDPCTTIYVAATEPVPEPVQEPKSITVYASVTLPES",
                        "length": 337,
                        "molWeight": 37201,
                        "crc64": "F24FDE8F6BDA985B",
                        "md5": "246583275688D762B2F35467EAB3FE5C",
                    },
                    "organism": {
                        "taxonId": 9685,
                        "commonName": "Cat",
                        "synonyms": ["Felis silvestris catus"],
                        "scientificName": "Felis catus",
                        "evidences": [{"evidenceCode": "ECO:0000313", "id": "BAN42597.1", "source": "EMBL"}],
                        "lineage": [
                            "Eukaryota",
                            "Metazoa",
                            "Chordata",
                            "Craniata",
                            "Vertebrata",
                            "Euteleostomi",
                            "Mammalia",
                            "Eutheria",
                            "Laurasiatheria",
                            "Carnivora",
                            "Feliformia",
                            "Felidae",
                            "Felinae",
                            "Felis",
                        ],
                    },
                    "proteinExistence": "2: Evidence at transcript level",
                    "uniProtkbId": "W6JD38_FELCA",
                    "primaryAccession": "W6JD38",
                    "references": [
                        {
                            "referenceComments": [
                                {
                                    "type": "TISSUE",
                                    "value": "Thymus",
                                    "evidences": [
                                        {"evidenceCode": "ECO:0000313", "id": "BAN42597.1", "source": "EMBL"}
                                    ],
                                }
                            ],
                            "referenceNumber": 1,
                            "referencePositions": ["NUCLEOTIDE SEQUENCE"],
                            "citation": {
                                "firstPage": "1085",
                                "lastPage": "1089",
                                "volume": "75",
                                "citationCrossReferences": [
                                    {"database": "PubMed", "id": "23535266"},
                                    {"database": "DOI", "id": "10.1292/jvms.13-0003"},
                                ],
                                "authors": [
                                    "Hara Y.",
                                    "Suzuki J.",
                                    "Noguchi K.",
                                    "Terada Y.",
                                    "Shimoda H.",
                                    "Mizuno T.",
                                    "Maeda K.",
                                ],
                                "publicationDate": "2013",
                                "title": "Function of feline signaling lymphocyte activation molecule as a receptor of canine distemper virus.",
                                "id": "23535266",
                                "journal": "J. Vet. Med. Sci.",
                                "citationType": "journal article",
                            },
                            "evidences": [{"evidenceCode": "ECO:0000313", "id": "BAN42597.1", "source": "EMBL"}],
                        }
                    ],
                    "features": [
                        {
                            "featureId": "PRO_5016357255",
                            "location": {
                                "start": {"value": 19, "modifier": "EXACT"},
                                "end": {"value": 337, "modifier": "EXACT"},
                            },
                            "type": "Chain",
                            "description": "",
                            "evidences": [{"evidenceCode": "ECO:0000256", "id": "SignalP", "source": "SAM"}],
                        },
                        {
                            "location": {
                                "start": {"value": 1, "modifier": "EXACT"},
                                "end": {"value": 18, "modifier": "EXACT"},
                            },
                            "type": "Signal",
                            "description": "",
                            "evidences": [{"evidenceCode": "ECO:0000256", "id": "SignalP", "source": "SAM"}],
                        },
                    ],
                    "extraAttributes": {
                        "countByCommentType": {"SUBCELLULAR LOCATION": 1, "CAUTION": 1},
                        "countByFeatureType": {"Signal": 1, "Chain": 1, "Transmembrane": 1, "Domain": 1},
                        "uniParcId": "UPI000298A0A1",
                    },
                },
            ]
        },
    ],
    schema=EXPECTED_SCHEMA,
)
