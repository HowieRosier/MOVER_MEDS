"""`MOVER_SIS` codes that end in a unit, tested with suMEDS's shared `UnitComponentContract`.

Only the medication codes end in their unit (`MEDICATION//{drug}//{Drug_units}`); the wide tables have one
unit per column, so their unit is metadata only. `expected_unit_events` pins the events the contract finds,
so a new code that ends in a unit is a conscious change here.
"""

from sumeds.testing.contracts import UnitComponentContract


class TestSisUnitComponents(UnitComponentContract):
    spec = "MOVER_SIS"
    expected_unit_events = ("patient_medication/medication",)
    require_unit_in_code = True
