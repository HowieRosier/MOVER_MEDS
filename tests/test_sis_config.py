"""Offline checks of the packaged `MOVER_SIS` spec and its agreement with its pre-stage.

``MessyConfig.load`` resolves the registered entry point to the packaged spec and compiles every event block.
The other tests check what the pre-stage's checks rest on: that the spec parses exactly the time and numeric
columns the pre-stage validates, in the same layouts, that every column of a wide table has its block, and
that the free-text procedure never becomes part of a code.
"""

import re
from pathlib import Path

import yaml
from MEDS_extract.config import MessyConfig
from sis_synthetic import RAW_VERSION, TABLES

from MOVER_MEDS.sis_pre_MEDS import (
    COHORT_TABLE,
    NUMERIC_COLUMNS,
    OTHER_TABLES,
    STAGE_NAME,
    TIME_COLUMNS,
)

SPEC = "MOVER_SIS"
CONFIG_FP = Path(__file__).parents[1] / "src" / "MOVER_MEDS" / "sis_event_configs.yaml"
NOT_TABLES = {"etl", "sources", "_defaults"}
#: Wide table -> the prefix of its codes.
WIDE = {
    "patient_labs": "LAB",
    "patient_vitals": "VITAL",
    "patient_observations": "OBSERVATION",
    "patient_ventilator": "VENT",
}


def _raw() -> dict:
    return yaml.safe_load(CONFIG_FP.read_text())


def _tables() -> dict[str, dict]:
    return {t: body for t, body in _raw().items() if t not in NOT_TABLES}


def _strings(node) -> list[str]:
    if isinstance(node, str):
        return [node]
    if isinstance(node, dict):
        return [s for value in node.values() for s in _strings(value)]
    if isinstance(node, list):
        return [s for value in node for s in _strings(value)]
    return []


def test_registered_spec_loads():
    config = MessyConfig.load(SPEC)
    assert config.dataset_name == SPEC
    raw = _raw()
    assert raw["etl"]["dataset_name"] == SPEC
    assert raw["sources"] == {"dataset_version": RAW_VERSION}
    assert set(config.table_prefixes) == {COHORT_TABLE, *OTHER_TABLES} == set(TABLES)


def test_the_pre_stage_and_its_side_tables_are_wired():
    raw = _raw()
    assert raw["etl"]["pre_stages"] == [STAGE_NAME]
    assert [next(iter(s)) if isinstance(s, dict) else s for s in raw["etl"]["post_stages"]] == [
        "sumeds_link_unit_siblings",
        "sumeds_normalize_units",
    ]
    for body in _tables().values():
        joins = body["_table"]["joins"]
        # Every table takes its subject from `subjects`, joined on the id as text.
        assert joins["subjects"] == {"left_on": "_pid", "right_on": "PID", "cols": ["subject_id"]}
        assert body["_table"]["cols"]["_pid"] == "$PID::str"
    joined = {target for body in _tables().values() for target in body["_table"]["joins"]}
    assert joined == {"subjects", "procedures", "drug_names", "io_types"}


def test_the_spec_parses_exactly_the_times_the_pre_stage_checks():
    parse = re.compile(r"""\$`?(\w+)`?::\?"(%[^"]+)\"""")
    parsed: dict[str, dict[str, tuple[str, ...]]] = {}
    for table, body in _tables().items():
        for name, block in body.items():
            if name != "_table":
                assert not any('::?"%' in s or '::"%' in s for s in _strings(block)), f"{table}/{name}"
        for expr in body["_table"]["cols"].values():
            # Strict parsing would stop the run at the first `\N`.
            assert '::"%' not in expr
            for column, layout in parse.findall(expr):
                parsed.setdefault(table, {}).setdefault(column, ())
                parsed[table][column] += (layout,)
    assert parsed == TIME_COLUMNS


def test_the_spec_reads_exactly_the_numbers_the_pre_stage_checks():
    number = re.compile(r"\$(\w+)::\?float64")
    read = {
        table: {c for s in _strings(body) for c in number.findall(s)} for table, body in _tables().items()
    }
    assert {t: cols for t, cols in read.items() if cols} == {t: set(c) for t, c in NUMERIC_COLUMNS.items()}


def test_every_column_of_a_wide_table_has_its_block():
    for table, prefix in WIDE.items():
        body = _tables()[table]
        codes = {
            c
            for name, block in body.items()
            if name != "_table"
            for c in re.findall(rf"{prefix}//(\w+)", block["code"])
        }
        assert codes == set(NUMERIC_COLUMNS[table]), table
        for name, block in body.items():
            if name == "_table":
                continue
            # A missing cell gives no event: the code is null where the value is.
            column = re.search(r"\$(\w+)::\?float64", block["numeric_value"]).group(1)
            assert block["code"].endswith(f" if ${column}::?float64 == ${column}::?float64"), (
                f"{table}/{name}"
            )


def test_every_event_describes_its_codes():
    undescribed = {
        f"{table}/{name}"
        for table, body in _tables().items()
        for name, block in body.items()
        if name != "_table" and not block.get("_metadata", {}).get("_self", {}).get("description")
    }
    assert not undescribed


def test_every_ventilator_code_says_the_table_is_truncated():
    for name, block in _tables()["patient_ventilator"].items():
        if name != "_table":
            description = " ".join(block["_metadata"]["_self"]["description"].split())
            assert "truncated at a spreadsheet's row limit" in description, name
            assert "about 29% of the surgeries" in description, name


def test_free_text_is_never_part_of_a_code():
    for table, body in _tables().items():
        for name, block in body.items():
            if name not in ("_table", "procedure"):
                assert not re.search(r"\$`?[Pp]rocedure", " ".join(_strings(block))), f"{table}/{name}"
    procedure = _tables()[COHORT_TABLE]["procedure"]
    assert procedure["code"] == '"PROCEDURE" if ($procedure ?? "") != ""'
    assert procedure["text_value"] == "$procedure"
