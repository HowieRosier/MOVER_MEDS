"""End-to-end run of `meds-extract-run spec=MOVER_SIS` over a tiny, fully synthetic SIS release.

`sis_synthetic.py` writes made-up rows in the layout of the EMR folder of MOVER's `sis_emr.tar.gz`; this runs
the registered spec over them (which covers the entry points and the pre-stage too) and checks the spec's
mechanics: joins and repaired ids, both time layouts, `\\N`, one event per filled cell of a wide table,
units, which rows become which events. It does not check that the real release still matches the spec: only
a run over the real files can do that (README, "MOVER_SIS: the SIS EMR").
"""

from datetime import datetime, timedelta
from pathlib import Path

import polars as pl
import pyarrow.parquet as pq
import pytest
import yaml
from meds import CodeMetadataSchema, DataSchema
from sis_synthetic import N_SUBJECTS, RAW_VERSION, write_sis_input
from sumeds.testing import dataset_metadata, read_codes, run_cli

SPEC = "MOVER_SIS"
CONFIG_FP = Path(__file__).parents[1] / "src" / "MOVER_MEDS" / "sis_event_configs.yaml"
#: A Julian year, the year the spec uses to turn an age into a birth time.
YEAR = timedelta(days=365.25)


@pytest.fixture(scope="module")
def meds_output(tmp_path_factory) -> Path:
    raw = write_sis_input(tmp_path_factory.mktemp("raw_sis") / "EMR")
    output_dir = tmp_path_factory.mktemp("sis") / "MEDS_cohort"
    run_cli(
        "meds-extract-run",
        f"spec={SPEC}",
        f"output_dir={output_dir}",
        "do_download=false",
        f"input_dir={raw}",
    )
    return output_dir


@pytest.fixture(scope="module")
def events(meds_output: Path) -> pl.DataFrame:
    shards = sorted((meds_output / "data").rglob("*.parquet"))
    return pl.concat([pl.read_parquet(fp) for fp in shards], how="diagonal_relaxed")


def of(events: pl.DataFrame, subject: int, prefix: str) -> pl.DataFrame:
    """The events of one subject whose code starts with `prefix`, in time order."""
    return events.filter((pl.col("subject_id") == subject) & pl.col("code").str.starts_with(prefix)).sort(
        "time", "code"
    )


def test_layout_and_identity(meds_output: Path):
    for fp in sorted((meds_output / "data").rglob("*.parquet")):
        DataSchema.validate(pq.read_table(fp))
    dataset = dataset_metadata(meds_output)
    assert dataset["dataset_name"] == SPEC
    assert dataset["dataset_version"].startswith(f"{RAW_VERSION}:")
    assert dataset["description_uri"] == "https://mover.ics.uci.edu/"
    splits = pl.read_parquet(meds_output / "metadata" / "subject_splits.parquet")
    assert sorted(splits["subject_id"]) == list(range(1, N_SUBJECTS + 1))
    assert {p.name for p in meds_output.iterdir()} == {".logs", ".meds_extract_run", "data", "metadata"}


def test_every_event_block_produces_events(events: pl.DataFrame):
    spec = yaml.safe_load(CONFIG_FP.read_text())
    blocks = {
        f"{table}/{name}"
        for table, body in spec.items()
        if table not in {"etl", "sources", "_defaults"}
        for name in body
        if not name.startswith("_")
    }
    # The synthetic release fills no cell of these columns.
    unfilled = {
        f"patient_observations/{c.lower()}"
        for c in (
            *("SVV", "PAPs", "PAPm", "PAPd", "LAPm", "Cer_ox_r", "Cer_ox_l", "Temp2"),
            *("SBP_FEM", "MAP_FEM", "DBP_FEM", "ICPm", "DBP_ART"),
        )
    }
    assert set(events["source_block"].unique()) == blocks - unfilled


def test_the_subjects_are_the_surgeries_and_the_repaired_ids_join(events: pl.DataFrame):
    assert sorted(events["subject_id"].unique()) == list(range(1, N_SUBJECTS + 1))
    # Subject 1's id is in scientific notation in patient_information and patient_medication (3 digits)
    # and patient_ventilator (6 digits), and intact elsewhere: all of its tables are there.
    families = set(of(events, 1, "")["code"].str.extract(r"^([A-Z_]+)"))
    assert families >= {
        "OR_IN",
        "MEDICATION",
        "LAB",
        "IO",
        "VITAL",
        "OBSERVATION",
        "VENT",
        "A_LINE_PLACEMENT",
    }
    # The orphan's rows (a medication, a vital) are not converted.
    assert events.filter(pl.col("code") == "MEDICATION//Cefazolin//mg").height == 1


def test_surgery_events(events: pl.DataFrame):
    first = of(events, 1, "").filter(pl.col("source_block").str.starts_with("patient_information/"))
    assert first.select("time", "code", "numeric_value", "text_value").rows() == [
        (None, "SEX//F", None, None),
        (datetime(2016, 3, 4, 8, 0) - 70.5 * YEAR, "MEDS_BIRTH", None, None),
        (datetime(2016, 3, 4, 8, 0), "HEIGHT", 170.0, None),
        (datetime(2016, 3, 4, 8, 0), "OR_IN", None, None),
        # Free text in text_value only, with its blanks and line break collapsed.
        (datetime(2016, 3, 4, 8, 0), "PROCEDURE", None, "CABG X3 ON PUMP"),
        (datetime(2016, 3, 4, 8, 0), "WEIGHT", 80.5, None),
        (datetime(2016, 3, 4, 8, 30), "SURGERY//START", None, None),
        (datetime(2016, 3, 4, 11, 30), "SURGERY//END", None, None),
        (datetime(2016, 3, 4, 12, 0), "OR_OUT", None, None),
    ]
    # Subject 2: an infant (age 0) with a padded sex; subject 3: an age above 100 (not capped), no height,
    # a weight of 0 (no event) and no procedure.
    births = dict(events.filter(pl.col("code") == "MEDS_BIRTH").select("subject_id", "time").rows())
    assert births[2] == datetime(2016, 3, 5, 8, 0) - 0.5 * YEAR
    assert births[3] == datetime(2016, 3, 6, 8, 0) - 101.5 * YEAR
    assert of(events, 2, "SEX")["code"].to_list() == ["SEX//M"]
    assert not {"HEIGHT", "WEIGHT", "PROCEDURE"} & set(of(events, 3, "")["code"])
    assert events.filter(pl.col("code") == "MEDS_BIRTH").height == N_SUBJECTS


def test_medications_and_infusions(events: pl.DataFrame):
    meds = of(events, 1, "MEDICATION//").select("time", "code", "numeric_value").rows()
    assert meds == [
        (datetime(2016, 3, 4, 8, 5), "MEDICATION//Fentanyl//mcg", 100.0),
        # Two blanks in the drug name collapsed; the dose of an infusion is the amount given.
        (datetime(2016, 3, 4, 8, 10), "MEDICATION//Propofol drip//mcg", 500000.0),
        (datetime(2016, 3, 4, 9, 0), "MEDICATION//Plasmalyte//mL", 600.0),
        (datetime(2016, 3, 4, 9, 30), "MEDICATION//END//Propofol drip", None),
        (datetime(2016, 3, 4, 10, 0), "MEDICATION//END//Plasmalyte", None),
    ]
    # An exact duplicate row is one event.
    assert of(events, 2, "MEDICATION//").height == 1


def test_intake_and_output(events: pl.DataFrame):
    io = of(events, 1, "IO//").select("time", "code", "numeric_value").rows()
    assert io == [
        # The fluid that patient_medication records too, kept under its own code.
        (datetime(2016, 3, 4, 10, 0), "IO//INPUT//Plasmalyte", 600.0),
        (datetime(2016, 3, 4, 11, 0), "IO//OUTPUT//Ebl", 50.0),
        (datetime(2016, 3, 4, 11, 0), "IO//OUTPUT//Urine", 100.0),
        # A volume of 0 takes its type's direction.
        (datetime(2016, 3, 4, 11, 30), "IO//OUTPUT//Urine", 0.0),
    ]
    assert of(events, 2, "IO//")["code"].to_list() == ["IO//UNK//Cell saver blood"]


def test_wide_tables_give_one_event_per_filled_cell(events: pl.DataFrame):
    vitals = of(events, 1, "VITAL//").filter(pl.col("time") == datetime(2016, 3, 4, 8, 1))
    # `\N` gives no event; an HRe of 0 (an artefact) is kept as recorded.
    assert dict(vitals.select("code", "numeric_value").rows()) == {
        "VITAL//HRe": 0.0,
        "VITAL//HRp": 75.0,
        "VITAL//SP02": 99.0,
    }
    obs = of(events, 1, "OBSERVATION//").select("time", "code", "numeric_value").rows()
    assert obs == [
        (datetime(2016, 3, 4, 8, 5), "OBSERVATION//MAP_ART", 85.0),
        (datetime(2016, 3, 4, 8, 5), "OBSERVATION//SBP_ART", -20.0),  # an artefact, kept
        (datetime(2016, 3, 4, 8, 5), "OBSERVATION//Temp", pytest.approx(36.1)),
        (datetime(2016, 3, 4, 8, 6), "OBSERVATION//MAP_ART", 86.0),  # the duplicate row: one event
        (datetime(2016, 3, 4, 8, 7), "OBSERVATION//CO", pytest.approx(4.2)),  # the other time layout
    ]
    labs = of(events, 1, "LAB//")
    assert labs.height == 11 and labs.filter(pl.col("code") == "LAB//Gluc").height == 2
    vent = dict(of(events, 1, "VENT//").select("code", "numeric_value").rows())
    assert vent["VENT//Agent_Fi//S"] == 2.0 and vent["VENT//Agent_Et//S"] == pytest.approx(1.8)
    assert len(vent) == 12
    # No agent: no agent values, the other columns are there.
    assert not of(events, 2, "VENT//Agent").height and of(events, 2, "VENT//").height == 8


def test_values_outside_the_operating_room_are_kept(events: pl.DataFrame):
    assert of(events, 4, "VITAL//")["time"].unique().to_list() == [datetime(2015, 3, 9, 8, 1)]


def test_other_events(events: pl.DataFrame):
    assert of(events, 1, "A_LINE_PLACEMENT")["code"].to_list() == ["A_LINE_PLACEMENT//radial//left"]
    assert of(events, 1, "PROCEDURE_EVENT").select("time", "code").rows() == [
        (datetime(2016, 3, 4, 8, 12), "PROCEDURE_EVENT//Intubation"),
        (datetime(2016, 3, 4, 11, 40), "PROCEDURE_EVENT//Extubation"),
    ]
    padded = [c for c in events["code"].unique() if any(p != p.strip() or not p for p in c.split("//"))]
    assert not padded


def test_code_metadata(meds_output: Path):
    CodeMetadataSchema.validate(pq.read_table(meds_output / "metadata" / "codes.parquet"))
    rows = read_codes(meds_output)
    assert (
        rows["OR_IN"]["description"]
        == "Patient entered the operating room (MOVER SIS patient_information.OR_start)"
    )
    assert rows["MEDICATION//Propofol drip//mcg"]["description"].startswith("Medication given: Propofol drip")
    assert "truncated" in rows["VENT//TV"]["description"]
    # Units: in UCUM, the spelling as recorded in unit_source_value.
    assert (rows["VITAL//nSBP"]["unit"], rows["VITAL//nSBP"]["unit_source_value"]) == ("mm[Hg]", "mmHg")
    assert (rows["HEIGHT"]["unit"], rows["WEIGHT"]["unit"]) == ("cm", "kg")
    assert rows["IO//OUTPUT//Urine"]["unit"] == "mL" and rows["OBSERVATION//TOF"]["unit"] is None
    assert rows["MEDICATION//Fentanyl//mcg"]["unit"] == "ug"
    # A medication code ends in its unit: suMEDS links it to the code without it.
    assert rows["MEDICATION//Fentanyl//mcg"]["parent_codes"] == ["MEDICATION//Fentanyl"]
    assert rows["MEDICATION//Fentanyl"]["unit"] is None
