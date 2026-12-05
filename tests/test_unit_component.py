"""MOVER codes that end in a unit, tested with suMEDS's shared `UnitComponentContract`.

The contract finds every code of the spec whose last component is a unit and evaluates it with dftly,
as MEDS-Extract does: the component is the unit stripped, `UNK` where a row records none or a blank
one, and the `unit` metadata stays the raw column. `expected_unit_events` pins the events it finds, so
a new code that ends in a unit is a conscious change here. `require_unit_in_code` also checks that
every unit a row records is in its code.
"""

from typing import ClassVar

from sumeds.testing.contracts import UnitComponentContract


class TestUnitComponents(UnitComponentContract):
    spec = "MOVER"
    expected_unit_events = (
        "patient_labs/lab",
        "patient_medications/medication_administration",
    )
    require_unit_in_code = True
    # A flowsheet code ends in the unit as recorded (`UNK` where EPIC stores none); its `unit` is the unit
    # the item is known to be in (temperature in degF, weight in ounces, ...), so that suMEDS can normalise
    # it. The flowsheet pre-stage gives every row of an item the same `UNIT`, so a code has one unit.
    ignored_events: ClassVar = {
        "flowsheets/measurement": "a unit implied per item where the code has UNK (implied_unit)",
        "flowsheets/measurement_part": "the unit is implied per item where the code has UNK (mmHg)",
    }
