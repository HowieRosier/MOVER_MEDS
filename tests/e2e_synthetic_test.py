"""End-to-end run of the packaged ETL over a tiny, fully synthetic release.

`conftest.py` writes made-up rows in the layout of the EMR folder of MOVER's EPIC release, and this runs
`meds-extract-run spec=MOVER_EMR_only` over them with downloading disabled: the default spec without the
flowsheet measurements, which `test_measurements.py` runs, checking that every other event is this
build's. Driving it through the registered name rather than a path makes this test cover the entry-point
registration too, and the pre-stage with it. It leaves out the spec's suMEDS enrichment stage
(`skip_stages=[sumeds_enrich]`), which would otherwise fetch ontology packs; `test_run_with_enrichment.py`
runs the default spec over the same input, offline. It checks the spec's mechanics (joins, time rules,
units, which rows become which events), not that the real release still matches the spec: only a run over
the real files can do that, see "Summary statistics" in the README.
"""

from datetime import datetime, timedelta
from pathlib import Path

import polars as pl
import pyarrow.parquet as pq
import pytest
import yaml
from conftest import N_SUBJECTS, RAW_VERSION
from meds import CodeMetadataSchema, DataSchema
from sumeds.testing import dataset_metadata, read_codes, run_cli

SPEC = "MOVER_EMR_only"
CONFIG_FP = Path(__file__).parents[1] / "src" / "MOVER_MEDS" / "event_configs_EMR_only.yaml"
#: A Julian year, the year the spec uses to turn an age into a birth time.
YEAR = timedelta(days=365.25)


@pytest.fixture(scope="session")
def meds_output(tmp_path_factory, raw_dir: Path) -> Path:
    """The plain ETL: every stage but `sumeds_enrich`."""
    output_dir = tmp_path_factory.mktemp("plain") / "MEDS_cohort"
    run_cli(
        "meds-extract-run",
        f"spec={SPEC}",
        f"output_dir={output_dir}",
        "do_download=false",
        f"input_dir={raw_dir}",
        "skip_stages=[sumeds_enrich]",
    )
    return output_dir


@pytest.fixture(scope="session")
def events(meds_output: Path) -> pl.DataFrame:
    shards = sorted((meds_output / "data").rglob("*.parquet"))
    return pl.concat([pl.read_parquet(fp) for fp in shards], how="diagonal_relaxed")


def of(events: pl.DataFrame, subject: int, prefix: str) -> pl.DataFrame:
    """The events of one subject whose code starts with `prefix`, in time order."""
    return events.filter((pl.col("subject_id") == subject) & pl.col("code").str.starts_with(prefix)).sort(
        "time", "code"
    )


def test_layout_and_identity(meds_output: Path):
    data_files = sorted((meds_output / "data").rglob("*.parquet"))
    assert data_files, f"no data shards under {meds_output / 'data'}"
    for fp in data_files:
        DataSchema.validate(pq.read_table(fp))
    dataset = dataset_metadata(meds_output)
    assert dataset["dataset_name"] == SPEC
    assert dataset["dataset_version"].startswith(f"{RAW_VERSION}:")
    assert dataset["raw_source_id_columns"] == ["operation_id"]
    assert dataset["description_uri"] == "https://mover.ics.uci.edu/"
    splits = pl.read_parquet(meds_output / "metadata" / "subject_splits.parquet")
    assert sorted(splits["subject_id"]) == list(range(1, N_SUBJECTS + 1))
    assert set(splits["split"]) == {"train", "tuning", "held_out"}
    # The stage folders (the pre-stage's side tables among them) are deleted after a successful run.
    assert {p.name for p in meds_output.iterdir()} == {".logs", ".meds_extract_run", "data", "metadata"}
    assert (meds_output / ".logs" / "mover_side_tables.done").exists()


def test_every_event_block_produces_events(events: pl.DataFrame):
    spec = yaml.safe_load(CONFIG_FP.read_text())
    blocks = {
        f"{table}/{name}"
        for table, body in spec.items()
        if table not in {"etl", "sources", "_defaults"}
        for name in body
        if not name.startswith("_")
    }
    assert set(events["source_block"].unique()) == blocks


def test_the_subjects_are_the_patients_of_patient_information(events: pl.DataFrame, meds_output: Path):
    # Subject ids are the ranks of patient_information's MRNs. ORPHAN, whose id sorts first, has a lab
    # result and a diagnosis and no row in patient_information: it is no subject and gives no event.
    assert sorted(events["subject_id"].unique()) == list(range(1, N_SUBJECTS + 1))
    assert events.filter(pl.col("code") == "LAB//2345-7//mmol/L").height == 1  # P[8]'s, not ORPHAN's
    assert events.filter(pl.col("code") == "DIAGNOSIS//ICD//9CM//250.00").height == 0
    # Every subject of the splits has events (and the reverse).
    splits = pl.read_parquet(meds_output / "metadata" / "subject_splits.parquet")
    assert sorted(splits["subject_id"]) == sorted(events["subject_id"].unique())
    # P[3] (subject 4): a stay whose surgery has only a date, a missing sex, a lab result without a unit.
    assert sorted(events.filter(pl.col("subject_id") == 4)["code"]) == [
        "ANESTHESIA_TYPE//General",
        "ASA//2",
        "HOSPITAL_ADMISSION",
        "HOSPITAL_DISCHARGE//Home Routine",
        "ICU_ADMISSION_FLAG//No",
        "LAB//718-7//UNK",
        "PATIENT_CLASS//Hospital Outpatient Surgery",
        "PRIMARY_PROCEDURE//HERNIA",
        "SEX//UNK",
    ]


def test_a_stay_is_emitted_once_however_many_surgery_rows_it_has(events: pl.DataFrame):
    # Subject 1: one stay on three rows (one of them an exact duplicate) with two surgeries.
    assert of(events, 1, "HOSPITAL_ADMISSION")["time"].to_list() == [datetime(2020, 1, 2, 8, 5)]
    discharge = of(events, 1, "HOSPITAL_DISCHARGE")
    assert discharge.select("time", "code").rows() == [
        (datetime(2020, 1, 9, 12, 30), "HOSPITAL_DISCHARGE//Home Routine")
    ]
    assert discharge["numeric_value"].to_list() == [pytest.approx(7.2)]
    assert of(events, 1, "OR_IN")["operation_id"].to_list() == ["L01", "L02"]
    # The ICU flag is recorded per surgery: this stay has both values.
    assert of(events, 1, "ICU_ADMISSION_FLAG").select("time", "code").rows() == [
        (datetime(2020, 1, 9, 12, 30), "ICU_ADMISSION_FLAG//No"),
        (datetime(2020, 1, 9, 12, 30), "ICU_ADMISSION_FLAG//Yes"),
    ]
    # The events of a stay carry no operation_id (the surgery's own events do).
    stay = events.filter(pl.col("code").str.contains("^(HOSPITAL_|MEDS_|ICU_ADMISSION_FLAG|SEX)"))
    assert stay["operation_id"].null_count() == stay.height


def test_a_stay_needs_both_of_its_ends(events: pl.DataFrame):
    # Subject 7 has an admission time and no discharge time: no stay, but the surgery is there.
    assert of(events, 7, "HOSPITAL_").height == 0 and of(events, 7, "ICU_ADMISSION_FLAG").height == 0
    assert of(events, 7, "OR_IN")["time"].to_list() == [datetime(2022, 8, 1, 9, 0)]
    assert of(events, 7, "MEDS_BIRTH").height == 1


def test_in_hospital_deaths(events: pl.DataFrame):
    deaths = events.filter(pl.col("code") == "MEDS_DEATH").sort("subject_id")
    # Expired (subject 2) and Coroner (subject 3), at the hospital discharge.
    assert deaths.select("subject_id", "time").rows() == [
        (2, datetime(2021, 3, 8, 23, 10)),
        (3, datetime(2022, 7, 5, 7, 0)),
    ]
    assert of(events, 2, "HOSPITAL_DISCHARGE")["code"].to_list() == [
        "HOSPITAL_DISCHARGE//Expired",
        "HOSPITAL_DISCHARGE//Home Routine",
    ]


def test_birth_is_the_first_admission_minus_the_age_and_half_a_year(events: pl.DataFrame):
    births = dict(events.filter(pl.col("code") == "MEDS_BIRTH").select("subject_id", "time").rows())
    assert births[1] == datetime(2020, 1, 2, 8, 5) - 70.5 * YEAR
    # Subject 2: from the first stay (age 90), not from the later one (age 91).
    assert births[2] == datetime(2021, 3, 4, 10, 0) - 90.5 * YEAR
    assert 4 not in births  # no row in patient_information
    assert events.filter(pl.col("code") == "MEDS_BIRTH").height == N_SUBJECTS - 1
    # The age is not an event of its own (it follows from MEDS_BIRTH).
    assert events.filter(pl.col("code").str.starts_with("AGE")).height == 0


def test_surgery_events(events: pl.DataFrame):
    first = events.filter(pl.col("operation_id") == "L01").sort("time", "code")
    assert first.select("time", "code").rows() == [
        # The anesthesia type belongs to the anesthetic: it sits at the start of anesthesia.
        (datetime(2020, 1, 2, 8, 50), "ANESTHESIA//START"),
        (datetime(2020, 1, 2, 8, 50), "ANESTHESIA_TYPE//General"),
        (datetime(2020, 1, 2, 9, 0), "ASA//3"),
        (datetime(2020, 1, 2, 9, 0), "HEIGHT"),
        (datetime(2020, 1, 2, 9, 0), "OR_IN"),
        (datetime(2020, 1, 2, 9, 0), "PATIENT_CLASS//Inpatient Admission"),
        (datetime(2020, 1, 2, 9, 0), "PRIMARY_PROCEDURE//CABG"),
        (datetime(2020, 1, 2, 9, 0), "WEIGHT"),
        (datetime(2020, 1, 2, 13, 0), "OR_OUT"),
        (datetime(2020, 1, 2, 13, 10), "ANESTHESIA//END"),
        # The surgery's complication records sit at the discharge of its stay.
        (datetime(2020, 1, 9, 12, 30), "POSTOP_COMPLICATION//AN Post-op Complications//None"),
        (datetime(2020, 1, 9, 12, 30), "POSTOP_COMPLICATION//Other"),
    ]
    values = dict(first.filter(pl.col("numeric_value").is_not_null()).select("code", "numeric_value").rows())
    assert values["HEIGHT"] == pytest.approx(170.18, abs=1e-3)  # 5' 7
    assert values["WEIGHT"] == pytest.approx(2560.0 / 35.27396195, abs=1e-3)  # ounces
    second = events.filter(pl.col("operation_id") == "L02")
    assert second.filter(pl.col("code") == "HEIGHT")["numeric_value"].to_list() == [
        pytest.approx(171.45, abs=1e-3)
    ]  # 5' 7.5
    assert "ANESTHESIA_TYPE//UNK" in second["code"].to_list() and "ASA//2" in second["code"].to_list()
    # Without a start of anesthesia, the anesthesia type sits at the entry to the operating room, and says so.
    assert second.filter(pl.col("code") == "ANESTHESIA_TYPE//UNK").select("time", "text_value").rows() == [
        (datetime(2020, 1, 5, 14, 0), "OR_ENTRY")
    ]
    assert second.filter(pl.col("code") == "ANESTHESIA//START").height == 0
    # A missing ASA class is UNK, the organ-procurement surgery is class 6, and "9' .999" is no height.
    assert of(events, 2, "ASA")["code"].to_list() == ["ASA//UNK", "ASA//6"]
    assert of(events, 3, "HEIGHT").height == 0 and of(events, 3, "WEIGHT").height == 0
    # Timed by the entry to the operating room: no text_value.
    assert (
        first.filter(pl.col("code") != "POSTOP_COMPLICATION//Other")["text_value"].null_count()
        == first.height - 1
    )


def test_a_surgery_without_an_operating_room_time_falls_back_to_anesthesia_or_its_date(events: pl.DataFrame):
    surgery = "^(PRIMARY_PROCEDURE//|ASA//|PATIENT_CLASS//|HEIGHT$|WEIGHT$)"
    # Subject 5: no operating-room time, but the start of anesthesia; subject 6: only the date, so the end
    # of that day; subject 4: only the date, but discharged earlier that day, so the discharge. Each event
    # says which time it took.
    for subject, time, note in (
        (5, datetime(2022, 5, 6, 10, 0), "ANESTHESIA_START"),
        (6, datetime(2022, 5, 6, 23, 59, 59), "SURGERY_DATE_END_OF_DAY"),
        (4, datetime(2019, 12, 1, 16, 0), "SURGERY_DATE_AT_DISCHARGE"),
    ):
        rows = events.filter((pl.col("subject_id") == subject) & pl.col("code").str.contains(surgery))
        assert rows.height == (3 if subject == 4 else 5)  # subject 4 has no height or weight
        assert set(rows.select("time", "text_value").rows()) == {(time, note)}
        # The anesthesia type takes the same time, but at the start of anesthesia it needs no note.
        anesthesia = of(events, subject, "ANESTHESIA_TYPE//").select("time", "text_value").rows()
        assert anesthesia == [(time, None if note == "ANESTHESIA_START" else note)]
        assert set(rows["operation_id"]) == {"L04" if subject != 4 else "L09"}
        # No operating-room events without operating-room times.
        assert of(events, subject, "OR_").height == 0
    # The operating-room events never take a fallback time; the patient class is stripped.
    assert of(events, 3, "PATIENT_CLASS")["code"].to_list() == [
        "PATIENT_CLASS//Inpatient Admission",
        "PATIENT_CLASS//Hospital Inpatient Surgery",
    ]


def test_categorical_values_are_stripped_and_blank_is_unk(events: pl.DataFrame):
    # "General " in the release; " TRACHEOSTOMY "; an anesthesia type of blanks only.
    assert of(events, 2, "ANESTHESIA_TYPE")["code"].to_list() == [
        "ANESTHESIA_TYPE//General",
        "ANESTHESIA_TYPE//MAC",
    ]
    assert of(events, 3, "PRIMARY_PROCEDURE//")["code"].to_list() == [
        "PRIMARY_PROCEDURE//CRANIOTOMY",
        "PRIMARY_PROCEDURE//TRACHEOSTOMY",
    ]
    assert of(events, 8, "ANESTHESIA_TYPE")["code"].to_list() == ["ANESTHESIA_TYPE//UNK"]
    padded = [
        code
        for code in events["code"].unique()
        if any(part != part.strip() or not part for part in code.split("//"))
    ]
    assert not padded


def test_a_surgery_id_on_the_rows_of_two_patients_gives_each_row_its_events(events: pl.DataFrame):
    births = dict(events.filter(pl.col("code") == "MEDS_BIRTH").select("subject_id", "time").rows())
    for subject, age in ((5, 40.0), (6, 41.0)):
        assert of(events, subject, "HOSPITAL_ADMISSION")["time"].to_list() == [datetime(2022, 5, 6, 9, 0)]
        assert births[subject] == datetime(2022, 5, 6, 9, 0) - (age + 0.5) * YEAR
        # Each row's surgery events are its own patient's, at that row's time.
        assert of(events, subject, "PRIMARY_PROCEDURE//HERNIA")["operation_id"].to_list() == ["L04"]
    assert of(events, 5, "ANESTHESIA//START")["time"].to_list() == [datetime(2022, 5, 6, 10, 0)]
    # P[5]'s row has no anesthesia times: only its anesthesia type, at the surgery's (fallback) time.
    assert of(events, 6, "ANESTHESIA//").height == 0
    assert of(events, 6, "ANESTHESIA_TYPE//")["time"].to_list() == [datetime(2022, 5, 6, 23, 59, 59)]


def test_a_date_without_a_time_of_day_sits_at_the_end_of_its_day(events: pl.DataFrame):
    orders = events.filter(pl.col("code").str.contains("^MEDICATION//(START|END)//")).sort(
        "subject_id", "time", "code"
    )
    assert orders.select("subject_id", "time", "code").rows() == [
        # The order of medication 100 is on five MAR rows (one under the stay's other surgery): one start.
        (1, datetime(2020, 1, 2, 23, 59, 59), "MEDICATION//START//100"),
        # A start dated the day before its order sits on the day the order was placed.
        (1, datetime(2020, 1, 3, 23, 59, 59), "MEDICATION//START//100"),
        # Ordered on 2 January to start on the 3rd; it has no end date.
        (1, datetime(2020, 1, 3, 23, 59, 59), "MEDICATION//START//200"),
        (1, datetime(2020, 1, 5, 23, 59, 59), "MEDICATION//END//100"),
        # An end dated before the start gives no event.
        (8, datetime(2022, 9, 1, 23, 59, 59), "MEDICATION//START//200"),
    ]
    lda = dict(of(events, 1, "LDA//").select("code", "time").rows())
    assert lda == {
        "LDA//END//PIV Line//PIV": datetime(2020, 1, 4, 10, 0),  # no placement recorded
        "LDA//START//Wound//Wound": datetime(2020, 1, 2, 23, 59, 59),  # a date: the end of the day
        "LDA//END//Wound//Wound": datetime(2020, 1, 4, 10, 0),
        "LDA//START//Drain//Drain": datetime(2020, 1, 3, 9, 0),  # a date, removed at 09:00 that day
        "LDA//END//Drain//Drain": datetime(2020, 1, 3, 9, 0),
        "LDA//START//CVC Line//CVC": datetime(2020, 1, 2, 9, 30),
        "LDA//END//CVC Line//CVC": datetime(2020, 1, 5, 23, 59, 59),  # a date
        "LDA//START//Airway//Airway": datetime(2020, 1, 6, 23, 59, 59),  # both dates, the same day
        "LDA//END//Airway//Airway": datetime(2020, 1, 6, 23, 59, 59),
    }
    # The LDA times that were dates say so; the others do not.
    marked = of(events, 1, "LDA//").filter(pl.col("text_value") == "MOVED_TO_END_OF_DAY")["code"].to_list()
    assert sorted(marked) == [
        "LDA//END//Airway//Airway",
        "LDA//END//CVC Line//CVC",
        "LDA//START//Airway//Airway",
        "LDA//START//Drain//Drain",
        "LDA//START//Wound//Wound",
    ]
    assert of(events, 1, "LDA//")["text_value"].null_count() == 4
    # No event of the build sits at 00:00:00.
    timed = events.drop_nulls("time")
    assert timed.filter(pl.col("time").dt.time() == pl.time(0, 0, 0)).height == 0


def test_labs(events: pl.DataFrame):
    labs = of(events, 1, "LAB//").select("time", "code", "numeric_value", "text_value").rows()
    # The result repeated under the stay's second surgery is one event; "<0.5" keeps its text.
    assert labs == [
        (datetime(2020, 1, 2, 7, 30), "LAB//2160-0//mg/dL", pytest.approx(1.2), None),
        (datetime(2020, 1, 3, 7, 30), "LAB//2160-0//mg/dL", None, "<0.5"),
    ]
    # A unit with blanks around it is stripped in the code; a missing one is UNK.
    assert of(events, 8, "LAB//")["code"].to_list() == ["LAB//2160-0//umol/L", "LAB//2345-7//mg/dL"]
    assert events.filter(pl.col("code").str.starts_with("LAB//"))["operation_id"].null_count() == 6


def test_medication_administrations(events: pl.DataFrame):
    mar = of(events, 1, "MEDICATION_ADMINISTRATION//").select("time", "code", "numeric_value").rows()
    # The route sits before the unit, which stays the code's last part; it is stripped, UNK if missing.
    assert mar == [
        (
            datetime(2020, 1, 2, 8, 40),
            "MEDICATION_ADMINISTRATION//100//Given//IntraVENOUS//g",
            2.0,
        ),  # also repeated under L02
        (datetime(2020, 1, 2, 9, 0), "MEDICATION_ADMINISTRATION//200//New Bag//IntraVENOUS//UNK", None),
        (datetime(2020, 1, 2, 16, 40), "MEDICATION_ADMINISTRATION//100//Given//IntraVENOUS//g", 2.0),
        (datetime(2020, 1, 3, 8, 40), "MEDICATION_ADMINISTRATION//100//Given//Oral//mg", 2000.0),
    ]
    assert of(events, 8, "MEDICATION_ADMINISTRATION//")["code"].to_list() == [
        "MEDICATION_ADMINISTRATION//200//Given//UNK//mg"
    ]


def test_records_without_a_time_sit_at_the_discharge_of_their_stay(events: pl.DataFrame):
    dx = events.filter(pl.col("code").str.starts_with("DIAGNOSIS//")).sort("subject_id", "code")
    assert dx.select("subject_id", "time", "code", "text_value").rows() == [
        (1, datetime(2020, 1, 9, 12, 30), "DIAGNOSIS//ICD//9CM//428.0", "Heart failure"),
        (1, datetime(2020, 1, 9, 12, 30), "DIAGNOSIS//NAME//Frailty", None),
        (2, datetime(2021, 3, 8, 23, 10), "DIAGNOSIS//ICD//9CM//428.0", "CHF"),
        (8, datetime(2022, 9, 4, 15, 0), "DIAGNOSIS//ICD//9CM//V58.61", "Long-term anticoagulants"),
        (9, datetime(2022, 9, 5, 15, 0), "DIAGNOSIS//ICD//9CM//E878.8", "Surgical complication"),
    ]  # not: the row of a surgery that is not in patient_information, the row of another patient
    comp = events.filter(pl.col("code").str.starts_with("POSTOP_COMPLICATION//")).sort(
        "subject_id", "operation_id", "code"
    )
    assert comp.select("subject_id", "time", "code", "operation_id", "text_value").rows() == [
        (1, datetime(2020, 1, 9, 12, 30), "POSTOP_COMPLICATION//AN Post-op Complications//None", "L01", None),
        (
            1,
            datetime(2020, 1, 9, 12, 30),
            "POSTOP_COMPLICATION//Other",
            "L01",
            "a made-up note, written once",
        ),
        (
            1,
            datetime(2020, 1, 9, 12, 30),
            "POSTOP_COMPLICATION//AN Post-op Complications//Death",
            "L02",
            None,
        ),
        (1, datetime(2020, 1, 9, 12, 30), "POSTOP_COMPLICATION//AN Post-op Complications//None", "L02", None),
        (2, datetime(2021, 3, 8, 23, 10), "POSTOP_COMPLICATION//Cardiovascular//Arrhythmia", "L03", None),
        (3, datetime(2022, 7, 5, 7, 0), "POSTOP_COMPLICATION//AN Post-op Complications//Death", "L05", None),
    ]
    # A free-text note never becomes part of a code.
    assert not any("made-up" in code for code in events["code"].unique())


def test_code_metadata(meds_output: Path):
    CodeMetadataSchema.validate(pq.read_table(meds_output / "metadata" / "codes.parquet"))
    rows = read_codes(meds_output)
    assert (
        rows["HOSPITAL_ADMISSION"]["description"]
        == "Hospital admission (MOVER patient_information.HOSP_ADMSN_TIME)"
    )
    assert rows["ASA//6"]["description"].startswith("ASA physical status 6, brain-dead patient")
    # One description per code, however many names the release gives it.
    assert not [code for code, row in rows.items() if "\n" in (row["description"] or "")]
    assert rows["LAB//2160-0//mg/dL"]["description"].startswith(
        "Laboratory result: Creatinine (MOVER patient_labs"
    )
    assert rows["MEDICATION//START//200"]["description"].startswith(
        "Medication order, start: PROPOFOL (MOVER"
    )
    assert rows["MEDICATION//END//100"]["description"].startswith(
        "Medication order, end: CEFAZOLIN 2 G (MOVER"
    )
    # The ICD-9-CM diagnoses are described by suMEDS, which this run leaves out.
    assert rows["DIAGNOSIS//ICD//9CM//428.0"]["description"] is None
    assert rows["DIAGNOSIS//NAME//Frailty"]["description"].startswith(
        "Visit diagnosis recorded without a code: Frailty"
    )
    # Units: the code's last part, stripped; in codes.parquet as recorded, in UCUM where suMEDS knows it.
    assert rows["LAB//2345-7//mg/dL"]["unit"] == "mg/dL"
    assert rows["LAB//718-7//UNK"]["unit"] is None
    assert rows["MEDICATION_ADMINISTRATION//100//Given//IntraVENOUS//g"]["unit"] == "g"
    assert rows["MEDICATION_ADMINISTRATION//100//Given//IntraVENOUS//g"]["description"].startswith(
        "Medication administration record: CEFAZOLIN 2 G; action: Given; route: IntraVENOUS (MOVER"
    )
    assert rows["PATIENT_CLASS//Hospital Outpatient Surgery"]["description"].startswith(
        "Patient class of the surgery: Hospital Outpatient Surgery (MOVER"
    )
    assert (rows["HEIGHT"]["unit"], rows["WEIGHT"]["unit"]) == ("cm", "kg")
    assert rows["HOSPITAL_DISCHARGE//Expired"]["unit"] == "d"
    # A lab code names its LOINC code as a parent, and `sumeds_link_unit_siblings` gives codes that end in
    # a unit the code without it as a parent, with a row of its own.
    assert rows["LAB//2160-0//mg/dL"]["parent_codes"] == ["LOINC//2160-0", "LAB//2160-0"]
    assert rows["LAB//2160-0"]["unit"] is None and rows["LAB//2160-0"]["parent_codes"] == ["LOINC//2160-0"]
    assert rows["MEDICATION_ADMINISTRATION//100//Given//Oral//mg"]["parent_codes"] == [
        "MEDICATION_ADMINISTRATION//100//Given//Oral"
    ]
