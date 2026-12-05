"""Ids a spreadsheet rewrote in scientific notation: the matching, and the ETL over a release that has them.

Some `MRN` and `LOG_ID` values of MOVER's release look like numbers (all digits, or digits, `e`, digits), and
some tables went through a spreadsheet that wrote those in scientific notation with 3 or 6 significant digits.
The unit tests check `MOVER_MEDS.ids.resolve_ids`; the end-to-end tests add a made-up patient with such ids to
a copy of the synthetic release of `conftest.py`, run the pre-stage and the ETL on it, and check that the
patient is one subject with all of its rows. Every id here is made up.
"""

import shutil
from pathlib import Path

import polars as pl
import pytest
from conftest import N_SUBJECTS, TABLES
from sumeds.testing import run_cli

from MOVER_MEDS.ids import SCIENTIFIC, match_by_value, resolve_ids
from MOVER_MEDS.pre_MEDS import write_side_tables

#: A patient whose MRN is all digits, and another whose MRN a spreadsheet spells the same way with three
#: significant digits (9.88E+15), but not with six (9.87654E+15 and 9.87700E+15).
MRN_A, MRN_B = "9876543210123456", "9876999999999999"
#: Patient A's two surgeries: digits, `e`, digits (1.23E+134, 1.23457E+134), and all digits (5.55556E+15);
#: and patient B's surgery, which a spreadsheet spells as A's second with three significant digits
#: (5.56E+15), but not with six (5.55560E+15).
LOG_A1, LOG_A2, LOG_B = "123456789012e123", "5555555555555555", "5555599999999999"
#: An MRN in scientific notation that matches no intact MRN.
NO_MATCH = "4.44E+15"


def _pairs(*rows: tuple[str | None, str | None]) -> pl.DataFrame:
    return pl.DataFrame(rows, schema={"LOG_ID": pl.String, "MRN": pl.String}, orient="row")


def _changed(repairs: pl.DataFrame) -> dict[tuple, tuple]:
    """The rows whose ids are repaired: (LOG_ID, MRN) as written -> as repaired."""
    return {
        (log, mrn): (r_log, r_mrn)
        for log, mrn, r_log, r_mrn in repairs.rows()
        if (log, mrn) != (r_log, r_mrn)
    }


# --- Matching ---------------------------------------------------------------------------------------------


def test_both_spellings_of_both_kinds_of_number_like_id_are_matched():
    found = match_by_value(
        ["9.88E+15", "9.87654E+15", "1.23E+134", "1.23457E+134", "5.56E+15", "5.55556E+15"],
        [MRN_A, MRN_B, LOG_A1, LOG_A2, LOG_B, "00000000000000b1"],
    )
    assert found == {
        "9.88E+15": {MRN_A, MRN_B},
        "9.87654E+15": {MRN_A},
        "1.23E+134": {LOG_A1},
        "1.23457E+134": {LOG_A1},
        "5.56E+15": {LOG_A2, LOG_B},
        "5.55556E+15": {LOG_A2},
    }


def test_only_intact_finite_number_like_ids_are_candidates():
    # A value with a huge exponent is no finite number; a hex id with letters is no number; an id that is
    # not 16 characters is not intact.
    intact = ["1234e12345678901", "1234567890abcdef", "123456789012345"]
    assert match_by_value(["1.23E+15", "1.23E+14", "1.23E+1237"], intact) == {
        "1.23E+15": set(),
        "1.23E+14": set(),
        "1.23E+1237": set(),
    }


def test_a_unique_match_is_repaired_by_value_and_intact_ids_stay():
    repairs, counts = resolve_ids(
        _pairs(
            (LOG_A1, MRN_A),
            ("1.23E+134", "9.87654E+15"),
            ("5.55556E+15", MRN_A),
            ("00000000000000b1", "mrn-x"),
            (None, "9.87654E+15"),
            (None, None),
        )
    )
    assert repairs.height == 6  # one row per pair, nulls included
    assert _changed(repairs) == {
        ("1.23E+134", "9.87654E+15"): (LOG_A1, MRN_A),
        (None, "9.87654E+15"): (None, MRN_A),
    }
    assert counts["LOG_ID"] == {
        "in_scientific_notation": 2,
        "repaired_by_value": 1,
        "repaired_through_the_other_id": 0,
        "ambiguous": 0,
        "without_a_match": 1,  # 5.55556E+15: LOG_A2 occurs nowhere intact
        "standing_for_several_ids": 0,
    }


def test_an_ambiguous_mrn_is_decided_by_the_surgeries_of_its_rows():
    # 9.88E+15 is A's and B's spelling. Its row names surgery 1.23E+134, which is LOG_A1 by value, which an
    # intact row links to A only.
    repairs, counts = resolve_ids(_pairs((LOG_A1, MRN_A), (LOG_B, MRN_B), ("1.23E+134", "9.88E+15")))
    assert _changed(repairs) == {("1.23E+134", "9.88E+15"): (LOG_A1, MRN_A)}
    assert counts["MRN"]["repaired_through_the_other_id"] == 1 and counts["MRN"]["ambiguous"] == 0


def test_a_surgery_id_two_surgeries_share_is_decided_per_patient():
    # 5.56E+15 is LOG_A2 on A's row and LOG_B on B's: two surgeries, each repaired through its patient, who
    # may be written in scientific notation too.
    repairs, counts = resolve_ids(
        _pairs(
            (LOG_A2, MRN_A),
            (LOG_B, MRN_B),
            ("5.56E+15", "9.87654E+15"),
            ("5.56E+15", MRN_B),
            ("5.56E+15", "x"),
        )
    )
    assert _changed(repairs) == {
        ("5.56E+15", "9.87654E+15"): (LOG_A2, MRN_A),
        ("5.56E+15", MRN_B): (LOG_B, MRN_B),
    }
    # Patient x has no intact surgery: its row keeps the spelling.
    assert counts["LOG_ID"] == {
        "in_scientific_notation": 1,
        "repaired_by_value": 0,
        "repaired_through_the_other_id": 0,
        "ambiguous": 1,
        "without_a_match": 0,
        "standing_for_several_ids": 1,
    }


def test_an_ambiguous_mrn_without_a_deciding_row_stays_as_it_is():
    # 9.88E+15 is on a row of a surgery that no intact row links to a patient.
    repairs, counts = resolve_ids(_pairs((LOG_A1, MRN_A), (LOG_B, MRN_B), ("0000000000000c01", "9.88E+15")))
    assert _changed(repairs) == {}
    assert counts["MRN"] == {
        "in_scientific_notation": 1,
        "repaired_by_value": 0,
        "repaired_through_the_other_id": 0,
        "ambiguous": 1,
        "without_a_match": 0,
        "standing_for_several_ids": 0,
    }


def test_an_mrn_whose_rows_point_to_two_patients_stops_the_run():
    pairs = _pairs((LOG_A1, MRN_A), (LOG_B, MRN_B), (LOG_A1, "9.88E+15"), (LOG_B, "9.88E+15"))
    with pytest.raises(ValueError, match=r"^1 MRN spellings in scientific notation match several") as error:
        resolve_ids(pairs)
    assert not any(value in str(error.value) for value in (MRN_A, MRN_B, LOG_A1, LOG_B, "9.88E+15"))


# --- The ETL over a release with ids in scientific notation ---------------------------------------------


def _info(log_id: str, mrn: str, day: int, surgery: str) -> dict:
    return {"LOG_ID": log_id, "MRN": mrn, "DISCH_DISP": "Home Routine",
            "HOSP_ADMSN_TIME": f"10/{day}/22 7:00", "HOSP_DISCH_TIME": f"10/{day + 2}/22 15:00", "LOS": "2.3",
            "ICU_ADMIN_FLAG": "No", "BIRTH_DATE": "60", "SEX": "Female", "PRIMARY_ANES_TYPE_NM": "General",
            "ASA_RATING_C": "2.0", "PRIMARY_PROCEDURE_NM": surgery, "IN_OR_DTTM": f"10/{day}/22 9:00",
            "OUT_OR_DTTM": f"10/{day}/22 10:00", "AN_START_DATETIME": f"10/{day}/22 8:50",
            "AN_STOP_DATETIME": f"10/{day}/22 10:10", "PATIENT_CLASS_NM": "Inpatient Admission"}  # fmt: skip


def _lab(log_id: str, mrn: str, code: str, collected: str) -> dict:
    return {"LOG_ID": log_id, "MRN": mrn, "Lab Code": code, "Lab Name": "Made-up", "Observation Value": "1.0",
            "Measurement Units": "mg/dL", "Collection Datetime": collected}  # fmt: skip


#: Made-up rows, per table: patient A in scientific notation, in both forms, wherever the release has such
#: ids, and intact in the labs and medications; patient B's MRN intact everywhere, its surgery written as
#: A's second one in places.
ROWS = {
    "patient_information": [
        # 9.88E+15 is A's or B's spelling: the surgery decides.
        _info("1.23E+134", "9.88E+15", 1, "MADE-UP FIRST"),
        _info("5.55556E+15", "9.87654E+15", 10, "MADE-UP SECOND"),
        _info("5.56E+15", MRN_B, 20, "MADE-UP THIRD"),
    ],
    "patient_labs": [
        _lab(LOG_A1, MRN_A, "1111-1", "2022-10-01 08:00:00"),
        _lab(LOG_A2, MRN_A, "1111-1", "2022-10-10 08:00:00"),
        _lab(LOG_B, MRN_B, "2222-2", "2022-10-20 08:00:00"),
        # A patient id in scientific notation that matches nobody: not converted.
        _lab("L98", NO_MATCH, "3333-3", "2022-10-01 08:00:00"),
    ],
    "patient_medications": [
        {"LOG_ID": LOG_A1, "MRN": MRN_A, "MEDICATION_ID": "900", "MEDICATION_NM": "MADE-UP",
         "MAR_ACTION_NM": "Given", "MED_ACTION_TIME": "2022-10-01 09:10:00", "ADMIN_SIG": "1",
         "DOSE_UNIT_NM": "mg"},
    ],
    "patient_lda": [
        {"LOG_ID": "1.23457E+134", "MRN": "9.88E+15", "placement_instant": "10/1/22 9:20",
         "removal_instant": "10/2/22 9:20", "flo_meas_name": "Made-up", "Line_Group_Name": "Made-up"},
    ],
    "patient_procedure events": [
        {"LOG_ID": "5.56E+15", "MRN": "9.87654E+15", "EVENT_DISPLAY_NAME": "Made-up",
         "EVENT_TIME": "10/10/22 9:30"},
    ],
    # The surgery in scientific notation here, the patient intact: the stay is found through both repaired.
    "patient_visit": [
        {"LOG_ID": "1.23E+134", "mrn": MRN_A, "diagnosis_code": "111.1", "dx_name": "Made-up"},
        {"LOG_ID": "5.56E+15", "mrn": MRN_B, "diagnosis_code": "222.2", "dx_name": "Made-up"},
    ],
    # A's second surgery spelled as B's: the patient decides.
    "patient_post_op_complications": [
        {"LOG_ID": "5.56E+15", "MRN": "9.88E+15", "Element_abbr": "Made-up", "SMRTDTA_ELEM_VALUE": "None"},
    ],
}  # fmt: skip


def _release(raw_dir: Path, root: Path, rows: dict[str, list[dict]]) -> Path:
    release = root / "EPIC_EMR" / "EMR"
    shutil.copytree(raw_dir, release)
    for table, added in rows.items():
        columns = TABLES[table].columns
        assert all(set(row) <= set(columns) for row in added), f"a made-up {table} row has a column too many"
        new = pl.DataFrame(
            [{c: row.get(c) for c in columns} for row in added], schema=dict.fromkeys(columns, pl.String)
        )
        old = pl.read_csv(release / f"{table}.csv", infer_schema=False)
        pl.concat([old, new]).write_csv(release / f"{table}.csv")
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
    return pl.concat([pl.read_parquet(fp) for fp in shards], how="diagonal_relaxed").select(
        "subject_id", "time", "code", "numeric_value", "text_value", "operation_id"
    )


@pytest.fixture(scope="module")
def release(raw_dir: Path, tmp_path_factory) -> Path:
    return _release(raw_dir, tmp_path_factory.mktemp("sci_raw"), ROWS)


@pytest.fixture(scope="module")
def builds(raw_dir: Path, release: Path, tmp_path_factory) -> tuple[pl.DataFrame, pl.DataFrame]:
    """The ETL over the synthetic release and over the same release with the made-up rows."""
    base = _build(raw_dir, tmp_path_factory.mktemp("base") / "MEDS_cohort")
    repaired = _build(release, tmp_path_factory.mktemp("sci") / "MEDS_cohort")
    return base, repaired


def test_the_side_tables_carry_every_spelling(release: Path, tmp_path: Path):
    write_side_tables(release, tmp_path / "stage")
    subjects = pl.read_parquet(tmp_path / "stage" / "subjects.parquet")
    # A and B sort before the patients of the synthetic release, which therefore move up by two.
    assert subjects["subject_id"].n_unique() == N_SUBJECTS + 2
    by_spelling = dict(subjects.select("MRN", "subject_id").rows())
    assert {s: by_spelling[s] for s in (MRN_A, "9.88E+15", "9.87654E+15", MRN_B)} == {
        MRN_A: 1,
        "9.88E+15": 1,
        "9.87654E+15": 1,
        MRN_B: 2,
    }
    assert NO_MATCH not in by_spelling
    surgeries = pl.read_parquet(tmp_path / "stage" / "surgeries.parquet")
    stays = {(log, mrn): (rep, adm) for log, mrn, rep, adm, _ in surgeries.rows()}
    assert stays[("1.23E+134", "9.88E+15")] == (LOG_A1, "10/1/22 7:00")  # patient_information's spelling
    assert stays[("1.23E+134", MRN_A)] == (LOG_A1, "10/1/22 7:00")  # patient_visit's
    assert stays[("5.56E+15", "9.88E+15")] == (LOG_A2, "10/10/22 7:00")  # the complication's
    assert stays[("5.56E+15", MRN_B)] == (LOG_B, "10/20/22 7:00")  # the same spelling, B's surgery


def test_the_pre_stage_logs_the_repairs(release: Path, tmp_path: Path, caplog):
    with caplog.at_level("INFO", logger="MOVER_MEDS.pre_MEDS"):
        write_side_tables(release, tmp_path / "stage")
    lines = [r.getMessage() for r in caplog.records]
    few = "fewer than 20"
    assert any(
        line.startswith("MRNs a spreadsheet wrote in scientific notation")
        and line.endswith(
            f"{{'in_scientific_notation': '{few}', 'repaired_by_value': '{few}', "
            f"'repaired_through_the_other_id': '{few}', 'ambiguous': 0, 'without_a_match': '{few}', "
            "'standing_for_several_ids': 0}"
        )
        for line in lines
    )
    assert any(
        line.startswith("Rows of patient_lda by patient")
        and line.endswith(
            f"{{'rows': '{few}', 'rows_with_a_repaired_mrn': '{few}', 'rows_outside': 0, "
            "'patients_outside': 0, 'rows_outside_in_scientific_notation': 0}"
        )
        for line in lines
    )
    assert any(
        line.startswith("Rows of patient_labs by patient")
        and line.endswith(f"'rows_outside_in_scientific_notation': '{few}'}}")
        for line in lines
    )


def test_a_spelling_that_would_stand_for_two_patients_stops_the_run(raw_dir: Path, tmp_path: Path):
    # B's surgery under A's and B's three-digit spelling: A's rows point to A, this one to B.
    rows = {**ROWS, "patient_lda": [*ROWS["patient_lda"], {**ROWS["patient_lda"][0], "LOG_ID": LOG_B}]}
    release = _release(raw_dir, tmp_path / "conflict", rows)
    with pytest.raises(ValueError, match="MRN spellings in scientific notation match several intact ids"):
        write_side_tables(release, tmp_path / "stage")
    assert not (tmp_path / "stage").exists()


def test_the_patient_is_one_subject_with_all_of_its_rows(builds):
    _, events = builds
    assert sorted(events["subject_id"].unique()) == list(range(1, N_SUBJECTS + 3))
    a = events.filter(pl.col("subject_id") == 1)
    codes = sorted(a["code"])
    assert codes == sorted(
        [
            "SEX//Female", "MEDS_BIRTH",
            *["HOSPITAL_ADMISSION", "HOSPITAL_DISCHARGE//Home Routine", "ICU_ADMISSION_FLAG//No"] * 2,
            *["OR_IN", "OR_OUT", "ANESTHESIA//START", "ANESTHESIA//END", "ANESTHESIA_TYPE//General"] * 2,
            "ASA//2", "ASA//2", "PATIENT_CLASS//Inpatient Admission", "PATIENT_CLASS//Inpatient Admission",
            "PRIMARY_PROCEDURE//MADE-UP FIRST", "PRIMARY_PROCEDURE//MADE-UP SECOND",
            # The rows of the other tables, under every spelling of the patient.
            "LAB//1111-1//mg/dL", "LAB//1111-1//mg/dL", "MEDICATION_ADMINISTRATION//900//Given//UNK//mg",
            "LDA//START//Made-up//Made-up", "LDA//END//Made-up//Made-up", "PROCEDURE_EVENT//Made-up",
            "DIAGNOSIS//ICD//9CM//111.1", "POSTOP_COMPLICATION//Made-up//None",
        ]
    )  # fmt: skip
    # The surgery's events carry its intact LOG_ID, however patient_information spells it; the diagnosis
    # and the complication record sit at the discharge of their surgery's stay.
    assert set(a["operation_id"].drop_nulls()) == {LOG_A1, LOG_A2}
    untimed = a.filter(pl.col("code").str.contains("^(DIAGNOSIS|POSTOP_COMPLICATION)//"))
    timed = dict(untimed.select("code", "time").rows())
    assert {code: str(time) for code, time in timed.items()} == {
        "DIAGNOSIS//ICD//9CM//111.1": "2022-10-03 15:00:00",
        "POSTOP_COMPLICATION//Made-up//None": "2022-10-12 15:00:00",
    }
    assert not any(SCIENTIFIC.match(v) for v in events["operation_id"].drop_nulls())
    # B's surgery, spelled as A's second one, is B's.
    b = events.filter(pl.col("subject_id") == 2)
    assert set(b["operation_id"].drop_nulls()) == {LOG_B}
    diagnosis = b.filter(pl.col("code") == "DIAGNOSIS//ICD//9CM//222.2")
    assert [str(t) for t in diagnosis["time"]] == ["2022-10-22 15:00:00"]
    # The lab of the id that matches nobody is not converted.
    assert events.filter(pl.col("code").str.starts_with("LAB//3333-3")).height == 0


def test_the_other_patients_do_not_change(builds):
    base, events = builds
    shifted = base.with_columns(pl.col("subject_id") + 2)
    assert events.filter(pl.col("subject_id") > 2).sort(pl.all()).equals(shifted.sort(pl.all()))
