"""The packaged suMEDS rules load in suMEDS and resolve the codes the spec writes.

suMEDS's shared rules contract (`sumeds.testing.contracts.RulesContract`) checks that the rules are
packaged, registered under the spec's name, load in suMEDS with anchored patterns, that the spec runs
the suMEDS post-stages in order, and that the example codes resolve to exactly the expected rule and
vocabulary code. So this file only states what is MOVER's own. Nothing is read over the network; the
enrichment itself runs offline in `test_run_with_enrichment.py`.
"""

from typing import ClassVar

import pytest
from sumeds.testing.contracts import RulesContract

DIAGNOSIS_RULE = "mover-icd9cm-diagnoses"


class TestRules(RulesContract):
    rules_name = "MOVER"
    # The ETL has no post-stage of its own between `sumeds_normalize_units` and `sumeds_enrich`.
    own_post_stages: ClassVar = ()
    # code -> (ontology rule, vocabulary code); every other example code must match no rule.
    expected_ontology: ClassVar = {
        "DIAGNOSIS//ICD//9CM//428.0": (DIAGNOSIS_RULE, "428.0"),
        "DIAGNOSIS//ICD//9CM//428": (DIAGNOSIS_RULE, "428"),
        "DIAGNOSIS//ICD//9CM//250.00": (DIAGNOSIS_RULE, "250.00"),
        "DIAGNOSIS//ICD//9CM//V58.61": (DIAGNOSIS_RULE, "V58.61"),
        "DIAGNOSIS//ICD//9CM//E878.8": (DIAGNOSIS_RULE, "E878.8"),
    }

    @pytest.fixture(scope="class")
    @classmethod
    def example_codes(cls) -> list[str]:
        """The expected codes, and codes of other families and malformed codes that no rule may match."""
        others = [
            "MEDS_BIRTH",
            "HOSPITAL_DISCHARGE//Expired",
            "DIAGNOSIS//NAME//Frailty",
            "DIAGNOSIS//ICD//9CM//I50.23",  # an ICD-10-CM shape
            "DIAGNOSIS//ICD//9CM//4280",  # no dot
            "DIAGNOSIS//ICD//9CM//not-a-code",
            "LAB//2160-0//mg/dL",  # LOINC goes through the lab code's parent reference, not through a rule
            "MEDICATION//START//100",
            "POSTOP_COMPLICATION//Other",
        ]
        return [*cls.expected_ontology, *others]
