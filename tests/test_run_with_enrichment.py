"""`meds-extract-run spec=MOVER` runs the ETL and then suMEDS enrichment, offline.

The tests are suMEDS's shared enrichment contract (`sumeds.testing.contracts.EnrichmentContract`), run
over the synthetic release of `conftest.py`: once with `skip_stages=[sumeds_enrich]` (the plain ETL) and
once with the stage, against a tiny ontology source in suMEDS's `sumeds-ontologies/0.1` layout with
made-up titles, so nothing is read over the network. Further runs check the soft failure without packs,
its `suMEDS-enrich` retry, `strict` and `offline`. This file only states what is MOVER's own: the
synthetic packs and the codes, parents and descriptions it expects.
"""

from typing import ClassVar

from sumeds.testing import synthetic_title
from sumeds.testing.contracts import EnrichmentContract

HEART_FAILURE = "DIAGNOSIS//ICD//9CM//428.0"
ANTICOAGULANTS = "DIAGNOSIS//ICD//9CM//V58.61"
CREATININE = "LAB//2160-0//mg/dL"


class TestEnrichment(EnrichmentContract):
    rules_name = "MOVER"
    # vocabulary -> (release, code -> parent; None for a top-level code). E878.8 and the LOINC code 718-7
    # are deliberately missing, as codes suMEDS cannot validate would be: they must stay unenriched.
    packs: ClassVar = {
        "ICD9CM": ("fy2014", {"428": None, "428.0": "428", "V58": None, "V58.6": "V58", "V58.61": "V58.6"}),
        "LOINC": ("2.83", {"2160-0": None, "2345-7": None}),
    }
    # A validated ICD-9-CM code and its ancestors become the parents, each named with its pack title. A lab
    # code keeps the LOINC reference the ETL wrote and the unit-free stem; suMEDS names the LOINC code.
    expected_parents: ClassVar = {
        HEART_FAILURE: ["ICD9CM//428.0", "ICD9CM//428"],
        ANTICOAGULANTS: ["ICD9CM//V58.61", "ICD9CM//V58.6", "ICD9CM//V58"],
        CREATININE: ["LOINC//2160-0", "LAB//2160-0"],
    }
    # A diagnosis has no description of its own and takes the pack title; a lab keeps the ETL's.
    expected_descriptions: ClassVar = {
        HEART_FAILURE: synthetic_title("ICD9CM", "428.0"),
        ANTICOAGULANTS: synthetic_title("ICD9CM", "V58.61"),
    }
    unenriched_codes: ClassVar = [
        "DIAGNOSIS//ICD//9CM//E878.8",
        "DIAGNOSIS//NAME//Frailty",
        "LAB//718-7//UNK",
        "MEDICATION//START//100",
        "MEDS_BIRTH",
    ]
