"""A time after the release date cannot have been observed: the spec treats it as missing.

MOVER's release writes some times decades ahead: removal times whose two-digit year is 57 or 58 (one fixed
placeholder, shifted with each patient's dates) and planned ends of open medication orders (README, "Data
notes"). These tests add made-up rows with times after the release date, in every time column the spec reads,
to a copy of the synthetic release of `conftest.py`, run the ETL and the pre-stage on it, and check that no
event lies after the release date, that the rows' other events stay, that nothing else changes, and that the
pre-stage counts the late values of each column. Every value is made up.
"""

import shutil
from datetime import datetime, timedelta
from pathlib import Path

import polars as pl
import pytest
from conftest import N_SUBJECTS, TABLES, P
from sumeds.testing import run_cli

from MOVER_MEDS.pre_MEDS import write_side_tables

#: The end of the release date, 2024-01-20 (the spec's literal).
RELEASE_END = datetime(2024, 1, 20, 23, 59, 59)
#: Patients who are not in the synthetic release. Their MRNs sort after all of its MRNs, so the subject ids
#: of its patients do not change: `LATE_ONLY` is subject 13 and `LATE` subject 14.
LATE_ONLY, LATE = "mrn9999999999998", "mrn9999999999999"
#: P[9], subject 10, a plain stay in September 2022 (surgery L12); the made-up rows below add to it.
SUBJECT = 10
COLUMNS = ["subject_id", "time", "code", "numeric_value", "text_value", "operation_id"]
YEAR = timedelta(days=365.25)


def _lda(placed, removed, device, group) -> dict:
    return {"LOG_ID": "L12", "MRN": P[9], "placement_instant": placed, "removal_instant": removed,
            "flo_meas_name": device, "Line_Group_Name": group}  # fmt: skip


def _order(medication, name, end, status, action_time, dose, unit) -> dict:
    return {
        "ENC_TYPE_C": "3", "ENC_TYPE_NM": "Hospital Encounter", "LOG_ID": "L12", "MRN": P[9],
        "ORDERING_DATE": "2022-09-03 00:00:00", "ORDER_CLASS_NM": "Inpatient", "MEDICATION_ID": medication,
        "DISPLAY_NAME": "a", "MEDICATION_NM": name, "START_DATE": "2022-09-03 00:00:00", "END_DATE": end,
        "ORDER_STATUS_NM": status, "RECORD_TYPE": "PRE-OP", "MAR_ACTION_NM": "Given",
        "MED_ACTION_TIME": action_time, "ADMIN_SIG": dose, "DOSE_UNIT_NM": unit,
        "MED_ROUTE_NM": "SubCUTAneous",
    }  # fmt: skip


def _lab(value, collected) -> dict:
    return {"LOG_ID": "L12", "MRN": P[9], "ENC_TYPE_NM": "Hospital Encounter", "Lab Code": "2345-7",
            "Lab Name": "Glucose", "Observation Value": value, "Measurement Units": "mg/dL",
            "Abnormal Flag": "N", "Collection Datetime": collected}  # fmt: skip


#: Made-up rows, per table, to append to the synthetic release.
LATE_ROWS = {
    "patient_lda": [
        # The placeholder of the release (two-digit year 58): the placement stays, the removal is missing.
        _lda("9/3/22 10:00", "3/14/58 17:46", "PICC", "PICC Line"),
        # Removed on the release date itself, a minute before its end: kept.
        _lda("9/3/22 11:00", "1/20/24 23:59", "Port", "Implanted Port"),
        # Removed a minute into the day after the release date: missing.
        _lda("9/3/22 12:00", "1/21/24 0:01", "Stent", "Drain"),
        # No placement and the placeholder (two-digit year 57) as its removal: no event at all.
        _lda(None, "11/2/57 17:46", "Fistula", "Dialysis"),
    ],
    "patient_medications": [
        # An open order planned to end in 2039: the start and the administration stay, the end is missing.
        _order("300", "HEPARIN", "2039-09-03 00:00:00", "Sent", "2022-09-03 10:30:00", "5000", "Units"),
        # An order ending on the release date (kept), on a MAR row whose action time is in 2058 (missing).
        _order("301", "ENOXAPARIN", "2024-01-20 00:00:00", "Completed", "2058-03-14 17:46:00", "40", "mg"),
        # An order ending the day after the release date (missing), without an administration.
        _order("302", "ASPIRIN", "2024-01-21 00:00:00", "Completed", None, None, None),
    ],
    "patient_labs": [_lab("99", "2058-03-14 17:46:00"), _lab("98", "2024-01-20 23:59:59")],
    "patient_procedure events": [
        {"LOG_ID": "L12", "MRN": P[9], "EVENT_DISPLAY_NAME": "Extubation", "EVENT_TIME": "3/14/58 17:46"},
    ],
    "patient_information": [
        # A stay discharged after the release date: no stay events (nor the death its disposition states),
        # while the surgery, inside the release, keeps its events and the admission dates the birth.
        {"LOG_ID": "L20", "MRN": LATE, "DISCH_DISP": "Expired", "HOSP_ADMSN_TIME": "1/10/24 8:00",
         "HOSP_DISCH_TIME": "1/25/24 10:00", "LOS": "15.1", "ICU_ADMIN_FLAG": "Yes", "BIRTH_DATE": "61",
         "HEIGHT": "5' 9", "WEIGHT": "2900.0", "SEX": "Male", "PRIMARY_ANES_TYPE_NM": "General",
         "ASA_RATING_C": "2.0", "ASA_RATING": "Mild Systemic Disease", "PATIENT_CLASS_GROUP": "Inpatient",
         "PATIENT_CLASS_NM": "Inpatient Admission", "PRIMARY_PROCEDURE_NM": "HERNIA",
         "IN_OR_DTTM": "1/10/24 9:00", "OUT_OR_DTTM": "1/10/24 10:00", "AN_START_DATETIME": "1/10/24 8:50",
         "AN_STOP_DATETIME": "1/10/24 10:10"},
        # A patient whose only stay lies in 2058: no stay, and no birth dated from it; nor does its surgery,
        # dated in 2058 without an operating-room or anesthesia time, give an event. The sex remains.
        {"LOG_ID": "L21", "MRN": LATE_ONLY, "DISCH_DISP": "Home Routine", "HOSP_ADMSN_TIME": "3/1/58 8:00",
         "HOSP_DISCH_TIME": "3/5/58 9:00", "LOS": "4.0", "ICU_ADMIN_FLAG": "No", "BIRTH_DATE": "40",
         "SEX": "Female", "PRIMARY_ANES_TYPE_NM": "MAC", "ASA_RATING_C": "1.0", "ASA_RATING": "Healthy",
         "PRIMARY_PROCEDURE_NM": "HERNIA", "SURGERY_DATE": "3/1/58 0:00",
         "PATIENT_CLASS_NM": "Hospital Outpatient Surgery"},
    ],
    # The diagnosis and the complication record of the surgery whose stay ends after the release date.
    "patient_visit": [{"LOG_ID": "L20", "mrn": LATE, "diagnosis_code": "401.9", "dx_name": "Hypertension"}],
    "patient_post_op_complications": [
        {"LOG_ID": "L20", "MRN": LATE, "Element_Name": "AN POST-OP COMPLICATIONS",
         "CONTEXT_NAME": "ENCOUNTER", "Element_abbr": "AN Post-op Complications",
         "SMRTDTA_ELEM_VALUE": "None"},
    ],
}  # fmt: skip

#: The events the made-up rows of subject 10 add: (time, code).
ADDED_TO_SUBJECT = [
    (datetime(2022, 9, 3, 10, 0), "LDA//START//PICC Line//PICC"),
    (datetime(2022, 9, 3, 10, 30), "MEDICATION_ADMINISTRATION//300//Given//SubCUTAneous//Units"),
    (datetime(2022, 9, 3, 11, 0), "LDA//START//Implanted Port//Port"),
    (datetime(2022, 9, 3, 12, 0), "LDA//START//Drain//Stent"),
    (datetime(2022, 9, 3, 23, 59, 59), "MEDICATION//START//300"),
    (datetime(2022, 9, 3, 23, 59, 59), "MEDICATION//START//301"),
    (datetime(2022, 9, 3, 23, 59, 59), "MEDICATION//START//302"),
    (datetime(2024, 1, 20, 23, 59), "LDA//END//Implanted Port//Port"),
    (datetime(2024, 1, 20, 23, 59, 59), "LAB//2345-7//mg/dL"),
    (datetime(2024, 1, 20, 23, 59, 59), "MEDICATION//END//301"),
]


def _late_release(raw_dir: Path, root: Path) -> Path:
    release = root / "EPIC_EMR" / "EMR"
    shutil.copytree(raw_dir, release)
    for table, rows in LATE_ROWS.items():
        columns = TABLES[table].columns
        assert all(set(row) <= set(columns) for row in rows), f"a made-up {table} row has a column too many"
        added = pl.DataFrame(
            [{c: row.get(c) for c in columns} for row in rows], schema=dict.fromkeys(columns, pl.String)
        )
        old = pl.read_csv(release / f"{table}.csv", infer_schema=False)
        pl.concat([old, added]).write_csv(release / f"{table}.csv")
    return release


def _build(input_dir: Path, output_dir: Path) -> pl.DataFrame:
    run_cli(
        "meds-extract-run",
        "spec=MOVER_EMR_only",
        f"output_dir={output_dir}",
        "do_download=false",
        f"input_dir={input_dir}",
        "skip_stages=[sumeds_enrich]",
    )
    shards = sorted((output_dir / "data").rglob("*.parquet"))
    return pl.concat([pl.read_parquet(fp) for fp in shards], how="diagonal_relaxed").select(COLUMNS)


@pytest.fixture(scope="module")
def late_release(raw_dir: Path, tmp_path_factory) -> Path:
    return _late_release(raw_dir, tmp_path_factory.mktemp("late_raw"))


@pytest.fixture(scope="module")
def builds(raw_dir: Path, late_release: Path, tmp_path_factory) -> tuple[pl.DataFrame, pl.DataFrame]:
    """The ETL over the synthetic release and over the same release with the made-up rows."""
    base = _build(raw_dir, tmp_path_factory.mktemp("base") / "MEDS_cohort")
    late = _build(late_release, tmp_path_factory.mktemp("late") / "MEDS_cohort")
    return base, late


def _rows(events: pl.DataFrame, subjects) -> set[tuple]:
    return set(events.filter(pl.col("subject_id").is_in(list(subjects))).rows())


def test_no_event_lies_after_the_release_date(builds):
    _, late = builds
    after = late.filter(pl.col("time") > RELEASE_END)
    assert after.height == 0, f"events after the release date: {sorted(after.select('time', 'code').rows())}"


def test_the_events_of_the_other_rows_do_not_change(builds):
    base, late = builds
    others = [s for s in range(1, N_SUBJECTS + 1) if s != SUBJECT]
    assert _rows(late, others) == _rows(base, others)
    # Subject 10 keeps every event it had and gains exactly the events of its made-up rows that lie inside
    # the release: the placements, the order starts, the administration of 2022, and what happens on the
    # release date.
    assert _rows(base, [SUBJECT]) <= _rows(late, [SUBJECT])
    added = sorted((t, c) for _, t, c, *_ in _rows(late, [SUBJECT]) - _rows(base, [SUBJECT]))
    assert added == ADDED_TO_SUBJECT


def test_a_stay_that_ends_after_the_release_date_gives_no_stay_events(builds):
    _, late = builds
    codes = sorted(late.filter(pl.col("subject_id") == N_SUBJECTS + 2)["code"])
    assert codes == [
        "ANESTHESIA//END",
        "ANESTHESIA//START",
        "ANESTHESIA_TYPE//General",
        "ASA//2",
        "HEIGHT",
        "MEDS_BIRTH",
        "OR_IN",
        "OR_OUT",
        "PATIENT_CLASS//Inpatient Admission",
        "PRIMARY_PROCEDURE//HERNIA",
        "SEX//Male",
        "WEIGHT",
    ]  # no admission, discharge, death, ICU flag, diagnosis or complication record
    birth = late.filter((pl.col("subject_id") == N_SUBJECTS + 2) & (pl.col("code") == "MEDS_BIRTH"))["time"]
    assert birth.to_list() == [datetime(2024, 1, 10, 8, 0) - 61.5 * YEAR]


def test_an_admission_after_the_release_date_dates_no_birth(builds):
    _, late = builds
    assert sorted(late.filter(pl.col("subject_id") == N_SUBJECTS + 1)["code"]) == ["SEX//Female"]


def test_the_pre_stage_counts_the_late_times_of_every_column(late_release: Path, tmp_path: Path, caplog):
    with caplog.at_level("INFO", logger="MOVER_MEDS.pre_MEDS"):
        write_side_tables(late_release, tmp_path / "stage")
    lines = {r.getMessage() for r in caplog.records if r.getMessage().startswith("Times of ")}
    few = "fewer than 20"
    expected = {
        "patient_information": {
            "HOSP_ADMSN_TIME": few,
            "HOSP_DISCH_TIME": few,
            "IN_OR_DTTM": 0,
            "OUT_OR_DTTM": 0,
            "AN_START_DATETIME": 0,
            "AN_STOP_DATETIME": 0,
            "SURGERY_DATE": few,
        },
        "patient_labs": {"Collection Datetime": few},
        "patient_medications": {"ORDERING_DATE": 0, "START_DATE": 0, "END_DATE": few, "MED_ACTION_TIME": few},
        "patient_lda": {"placement_instant": 0, "removal_instant": few},
        "patient_procedure events": {"EVENT_TIME": few},
    }
    assert lines == {
        f"Times of {table} after the release date (2024-01-20; treated as missing, so the event they "
        f"would time is not emitted): {counts}"
        for table, counts in expected.items()
    }
