"""A tiny, fully synthetic MOVER-shaped release, shared by the tests.

The tables have the headers and file names of the EMR folder of MOVER's EPIC release (one file name
has a space) and the quirks the config handles: two-digit years, a patient id that is a string, one row
per surgery with the hospital stay repeated on it, exact duplicate rows, a surgery id used by two
patients, dates without a time of day, surgeries without an operating-room time, a height in feet and
inches, a weight in ounces, results that are
not numbers, units with blanks around them, a patient column spelled in lower case, a patient id that
other tables name and `patient_information` does not. Every value is made up; none comes from the real
dataset.

Subject ids are the ranks of the MRNs of `patient_information`, so patient `P[n]` below is subject
`n + 1`. `ORPHAN` has rows in other tables only and is no subject, although its id sorts first.

`patient_coding` and `patient_history` are read by the opt-in spec `MOVER_with_billing` only; the default
spec runs over the same folder and ignores them. The default spec also reads the flowsheet archive, which
`raw_dir` puts next to the `EPIC_EMR` folder (`write_flowsheet_archive`).
"""

import io
import tarfile
from pathlib import Path

import polars as pl
import pytest

from MOVER_MEDS import flowsheets as fs

#: Twelve patients, so that each of the train, tuning and held-out splits gets at least one subject.
P = [f"mrn{i:013d}" for i in range(1, 13)]
N_SUBJECTS = len(P)

#: A patient id that `patient_information` does not have: its rows are not converted.
ORPHAN = f"mrn{0:013d}"

#: The raw version the spec stamps (`sources.dataset_version`).
RAW_VERSION = "EPIC_EMR-2024-01-20"

_INFO_HEADER = [
    "LOG_ID", "MRN", "DISCH_DISP_C", "DISCH_DISP", "HOSP_ADMSN_TIME", "HOSP_DISCH_TIME", "LOS", "ICU_ADMIN_FLAG",
    "SURGERY_DATE", "BIRTH_DATE", "HEIGHT", "WEIGHT", "SEX", "PRIMARY_ANES_TYPE_NM", "ASA_RATING_C", "ASA_RATING",
    "PATIENT_CLASS_GROUP", "PATIENT_CLASS_NM", "PRIMARY_PROCEDURE_NM", "IN_OR_DTTM", "OUT_OR_DTTM",
    "AN_START_DATETIME", "AN_STOP_DATETIME",
]  # fmt: skip


def _info(
    log_id,
    mrn,
    disp,
    adm,
    disch,
    los,
    icu,
    age,
    height,
    weight,
    sex,
    anes,
    asa,
    asa_name,
    proc,
    in_or,
    out_or,
    an0,
    an1,
    surgery_date=None,
    patient_class="Inpatient Admission",
):
    return [
        log_id, mrn, None, disp, adm, disch, los, icu, surgery_date, age, height, weight, sex, anes, asa,
        asa_name, "Inpatient", patient_class, proc, in_or, out_or, an0, an1,
    ]  # fmt: skip


_INFO_ROWS = [
    # P[0]: one stay with two surgeries; the first surgery's row is in the release twice. SURGERY_DATE is a
    # date (at 0:00), as in the release.
    _info("L01", P[0], "Home Routine", "1/2/20 8:05", "1/9/20 12:30", "7.2", "Yes", "70", "5' 7", "2560.0", "Female",
          "General", "3.0", "Severe Systemic Disease", "CABG", "1/2/20 9:00", "1/2/20 13:00", "1/2/20 8:50", "1/2/20 13:10",
          "1/2/20 0:00"),
    _info("L01", P[0], "Home Routine", "1/2/20 8:05", "1/9/20 12:30", "7.2", "Yes", "70", "5' 7", "2560.0", "Female",
          "General", "3.0", "Severe Systemic Disease", "CABG", "1/2/20 9:00", "1/2/20 13:00", "1/2/20 8:50", "1/2/20 13:10",
          "1/2/20 0:00"),
    # The second surgery has an operating-room time but no start of anesthesia.
    _info("L02", P[0], "Home Routine", "1/2/20 8:05", "1/9/20 12:30", "7.2", "No", "70", "5' 7.5", "2560.0", "Female",
          None, "2.0", "Mild Systemic Disease", "WASHOUT", "1/5/20 14:00", "1/5/20 15:00", None, "1/5/20 15:10",
          "1/5/20 0:00"),
    # P[1]: dies in hospital at the age cap; a later stay of the same patient (organ procurement, ASA 6).
    # The anesthesia type has a blank after it, as some values of the release do.
    _info("L03", P[1], "Expired", "3/4/21 10:00", "3/8/21 23:10", "4.5", "Yes", "90", None, None, "Male",
          "General ", None, None, "LAPAROTOMY", "3/4/21 11:00", "3/4/21 14:00", "3/4/21 10:50", "3/4/21 14:10", "3/4/21 0:00"),
    _info("L07", P[1], "Home Routine", "3/9/21 8:00", "3/9/21 20:00", "0.5", "No", "91", None, None, "Male",
          "MAC", "6.0", "Brain Dead", "ORGAN PROCUREMENT", "3/9/21 9:00", "3/9/21 12:00", "3/9/21 8:50", "3/9/21 12:10",
          "3/9/21 0:00"),
    # P[2]: released to the coroner; two surgeries; a height that is no height; a patient class with blanks.
    _info("L05", P[2], "Coroner", "7/1/22 6:00", "7/5/22 7:00", "4.0", None, "55", "9' .999", None, "Male",
          "General", "3.0", None, "CRANIOTOMY", "7/1/22 8:00", "7/1/22 11:00", "7/1/22 7:50", "7/1/22 11:10", "7/1/22 0:00"),
    _info("L06", P[2], "Coroner", "7/1/22 6:00", "7/5/22 7:00", "4.0", None, "55", None, None, "Male",
          "General", "3.0", None, " TRACHEOSTOMY ", "7/2/22 12:00", "7/2/22 13:00", "7/2/22 11:50", "7/2/22 13:10",
          "7/2/22 0:00", " Hospital Inpatient Surgery "),
    # P[3]: a same-day stay whose surgery has no time but its date (so its events sit at the discharge, before
    # the end of the date), a missing sex and no age (so no birth).
    _info("L09", P[3], "Home Routine", "12/1/19 9:00", "12/1/19 16:00", "0.3", "No", None, None, None, None,
          "General", "2.0", "Mild Systemic Disease", "HERNIA", None, None, None, None, "12/1/19 0:00",
          "Hospital Outpatient Surgery"),
    # P[4] and P[5]: one surgery id on the rows of two patients (each row gives its own events). P[4]'s row
    # has the start of anesthesia but no operating-room time, P[5]'s neither.
    _info("L04", P[4], "Home Routine", "5/6/22 9:00", "5/7/22 9:00", "1.0", "No", "40", "6' 0", "3200.5", "Male",
          "MAC", "1.0", "Healthy", "HERNIA", None, None, "5/6/22 10:00", "5/6/22 11:00", "5/6/22 0:00",
          "Hospital Outpatient Surgery"),
    _info("L04", P[5], "Home Routine", "5/6/22 9:00", "5/7/22 9:00", "1.0", "No", "41", "6' 0", "3200.5", "Male",
          "MAC", "1.0", "Healthy", "HERNIA", None, None, None, None, "5/6/22 0:00", "Hospital Outpatient Surgery"),
    # P[6]: an admission without a discharge time (no stay is emitted); the surgery itself is.
    _info("L08", P[6], None, "8/1/22 7:00", None, None, "No", "33", "5' 2", "1920.0", "Female",
          "General", "2.0", "Mild Systemic Disease", "APPENDECTOMY", "8/1/22 9:00", "8/1/22 10:00", "8/1/22 8:50", "8/1/22 10:10",
          "8/1/22 0:00"),
    # P[7] .. P[11]: plain stays; the first one's anesthesia type is blanks only.
    *[
        _info(f"L{10 + i}", P[7 + i], "Home Routine", f"9/{i + 1}/22 7:00", f"9/{i + 4}/22 15:00", "3.3", "No", str(50 + i),
              "5' 10", "2800.0", "Female" if i % 2 else "Male", "General" if i else "   ", "2.0", "Mild Systemic Disease", "HERNIA",
              f"9/{i + 1}/22 9:00", f"9/{i + 1}/22 10:00", f"9/{i + 1}/22 8:50", f"9/{i + 1}/22 10:10", f"9/{i + 1}/22 0:00")
        for i in range(5)
    ],
]  # fmt: skip

#: `patient_coding`, read by the opt-in spec `MOVER_with_billing` only: billing codes, no time, no surgery.
_CODING_ROWS = [
    # P[0]: an ICD-10-CM code written twice with its name and once with the spreadsheet error, an ICD-10-PCS
    # code, a CPT code (no code set) whose NAME is a revenue centre, from two sources, an HCPCS code named `#NAME?`.
    (P[0], "3", "Final Diagnosis Primary Code Set", "Acute posthemorrhagic anemia", "ICD-10-CM", "D62"),
    (P[0], "3", "Final Diagnosis Primary Code Set", "Acute posthemorrhagic anemia", "ICD-10-CM", "D62"),
    (P[0], "3", "Final Diagnosis Primary Code Set", "#NAME?", "ICD-10-CM", "D62"),
    (P[0], "11", "ICD Procedure Primary Code Set", "Respiratory Ventilation, Greater than 96 Consecutive Hours", "ICD-10-PCS", "5A1955Z"),
    (P[0], "21", "Charge CPT Code", "MADE-UP REVENUE CENTRE", None, "99999"),
    (P[0], "22", "Coding CPT Code", "MADE-UP REVENUE CENTRE", None, "99999"),
    (P[0], "21", "Charge CPT Code", "#NAME?", None, "J9999"),
    # P[1]: two stays; an external cause.
    (P[1], "5", "External Cause of Injury Primary Code Set", "Unspecified fall, initial encounter", "ICD-10-CM", "W19.XXXA"),
    # P[6]: a stay without a discharge time (no stay is emitted): at the last event of its surgery.
    (P[6], "3", "Final Diagnosis Primary Code Set", "Acute appendicitis", "ICD-10-CM", "K35.80"),
    # A row cut short (no code) and a patient who is not in patient_information: not converted.
    (P[7], "3", "Final Di", None, None, None),
    (ORPHAN, "3", "Final Diagnosis Primary Code Set", "Acute posthemorrhagic anemia", "ICD-10-CM", "D62"),
]  # fmt: skip

#: `patient_history`, read by the opt-in spec only: the diagnoses in the patient's record, no time.
_HISTORY_ROWS = [
    # P[0]: a code with two names (the more frequent one describes it), a diagnosis without a code, a code
    # that has no ICD-9-CM shape.
    (P[0], "428.0", "Heart failure"),
    (P[0], "428.0", "Heart failure"),
    (P[0], "428.0", "CHF"),
    (P[0], None, "COVID-19"),
    (P[0], "IMO0001", "Reserved"),
    # P[3]: a stay whose surgery has no times; P[8]: a plain stay, the code under a third name.
    (P[3], "401.9", "Hypertension"),
    (P[8], "428.0", "Congestive heart failure"),
    # P[6]: no stay is emitted, the code sits at the surgery's last event; a patient who is not in
    # patient_information: not converted.
    (P[6], "401.9", "Hypertension"),
    (ORPHAN, "250.00", "Diabetes"),
]  # fmt: skip

TABLES: dict[str, pl.DataFrame] = {
    "patient_information": pl.DataFrame(_INFO_ROWS, schema=_INFO_HEADER, orient="row"),
    "patient_labs": pl.DataFrame(
        {
            # The last row is of a patient who is not in patient_information: it is not converted.
            "LOG_ID": ["L01", "L01", "L02", "L99", "L10", "L10", "L11", "L98"],
            "MRN": [P[0], P[0], P[0], P[3], P[7], P[7], P[8], ORPHAN],
            "ENC_TYPE_NM": ["Hospital Encounter"] * 8,
            # 2160-0 has two names (the more frequent one wins) and two units (unit siblings).
            "Lab Code": ["2160-0", "2160-0", "2160-0", "718-7", "2160-0", "2345-7", "2345-7", "2345-7"],
            "Lab Name": [
                "Creatinine",
                "Creatinine [Mass/volume]",
                "Creatinine",
                "Hemoglobin",
                "Creatinine",
                "Glucose",
                "Glucose",
                "Glucose",
            ],
            # The third row repeats the first under another surgery of the stay, as the release does.
            "Observation Value": ["1.2", "<0.5", "1.2", "13", "97", "101", "5.6", "6.1"],
            "Measurement Units": ["mg/dL", "mg/dL", "mg/dL", None, "umol/L", " mg/dL ", "mmol/L", "mmol/L"],
            "Reference Range": [None] * 8,
            "Abnormal Flag": ["N"] * 8,
            "Collection Datetime": [
                "2020-01-02 07:30:00",
                "2020-01-03 07:30:00",
                "2020-01-02 07:30:00",
                "2019-12-01 10:00:00",
                "2022-09-01 08:00:00",
                "2022-09-01 08:00:00",
                "2022-09-02 08:00:00",
                "2021-06-01 08:00:00",
            ],
        }
    ),
    "patient_medications": pl.DataFrame(
        {
            "ENC_TYPE_C": ["3"] * 6,
            "ENC_TYPE_NM": ["Hospital Encounter"] * 6,
            # The fifth row repeats the first under another surgery of the stay.
            "LOG_ID": ["L01", "L01", "L01", "L01", "L02", "L10"],
            "MRN": [P[0]] * 5 + [P[7]],
            # The three order dates are dates. The fourth row's order starts the day before it was placed
            # (the start then sits on the ordering day); the third row's the day after.
            "ORDERING_DATE": ["2020-01-02 00:00:00"] * 3
            + ["2020-01-03 00:00:00", "2020-01-02 00:00:00", "2022-09-01 00:00:00"],
            "ORDER_CLASS_NM": ["Normal"] * 6,
            "MEDICATION_ID": ["100", "100", "200", "100", "100", "200"],
            "DISPLAY_NAME": ["a"] * 6,
            # Medication 100 has a row without a name and 200 two spellings: one name per id.
            "MEDICATION_NM": [
                "CEFAZOLIN 2 G",
                "CEFAZOLIN 2 G",
                "PROPOFOL",
                None,
                "CEFAZOLIN 2 G",
                "PROPOFOL 10 MG/ML",
            ],
            "START_DATE": ["2020-01-02 00:00:00"] * 2
            + ["2020-01-03 00:00:00"]
            + ["2020-01-02 00:00:00"] * 2
            + ["2022-09-01 00:00:00"],
            # No end; an end before the start (the last row) gives no event.
            "END_DATE": ["2020-01-05 00:00:00"] * 2
            + [None]
            + ["2020-01-05 00:00:00"] * 2
            + ["2022-08-31 00:00:00"],
            "ORDER_STATUS_NM": ["Completed"] * 6,
            "RECORD_TYPE": ["PRE-OP"] * 6,
            "MAR_ACTION_NM": ["Given", "Given", "New Bag", "Given", "Given", "Given"],
            "MED_ACTION_TIME": [
                "2020-01-02 08:40:00",
                "2020-01-02 16:40:00",
                "2020-01-02 09:00:00",
                "2020-01-03 08:40:00",
                "2020-01-02 08:40:00",
                "2022-09-01 09:05:00",
            ],
            "ADMIN_SIG": ["2", "2", None, "2000", "2", "150"],
            "DOSE_UNIT_NM": ["g", "g", None, "mg", "g", "mg"],
            # A route with blanks around it, and one missing.
            "MED_ROUTE_NM": ["IntraVENOUS", "IntraVENOUS", " IntraVENOUS ", "Oral", "IntraVENOUS", None],
        }
    ),
    "patient_lda": pl.DataFrame(
        {
            "LOG_ID": ["L01"] * 5,
            "MRN": [P[0]] * 5,
            "description": ["x"] * 5,
            "properties_display": ["x"] * 5,
            "site": ["x"] * 5,
            # No placement; a date-only placement; one whose removal has a time later that day; a timed
            # placement with a date-only removal; both date-only on one day.
            "placement_instant": [None, "1/2/20 0:00", "1/3/20 0:00", "1/2/20 9:30", "1/6/20 0:00"],
            "removal_instant": ["1/4/20 10:00", "1/4/20 10:00", "1/3/20 9:00", "1/5/20 0:00", "1/6/20 0:00"],
            "flo_meas_name": ["PIV", "Wound", "Drain", "CVC", "Airway"],
            "Line_Group_Name": ["PIV Line", "Wound", "Drain", "CVC Line", "Airway"],
        }
    ),
    "patient_procedure events": pl.DataFrame(
        {
            "LOG_ID": ["L01", "L10"],
            "MRN": [P[0], P[7]],
            "EVENT_DISPLAY_NAME": ["Intubation", "Extubation"],
            "EVENT_TIME": ["1/2/20 9:05", "9/1/22 9:55"],
            "NOTE_TEXT": [None, None],
        }
    ),
    "patient_visit": pl.DataFrame(
        {
            # The fourth row's surgery is not in patient_information; the seventh names a patient who
            # is not the surgery's patient: neither gets a time. The last row's patient is not in
            # patient_information at all.
            "LOG_ID": ["L01", "L01", "L03", "L99", "L10", "L11", "L03", "L98"],
            "mrn": [P[0], P[0], P[1], P[3], P[7], P[8], P[0], ORPHAN],
            "diagnosis_code": ["428.0", None, "428.0", "401.9", "V58.61", "E878.8", "401.9", "250.00"],
            "dx_name": [
                "Heart failure",
                "Frailty",
                "CHF",
                "Hypertension",
                "Long-term anticoagulants",
                "Surgical complication",
                "Hypertension",
                "Diabetes",
            ],
        }
    ),
    "patient_post_op_complications": pl.DataFrame(
        {
            "LOG_ID": ["L03", "L01", "L02", "L05", "L02", "L01", "L99", "L03"],
            "MRN": [P[1], P[0], P[0], P[2], P[0], P[0], P[3], P[0]],
            "Element_Name": [
                "AN POST-OP COMPLICATION CARDIOVASCULAR",
                "AN POST-OP COMPLICATIONS",
                "AN POST-OP COMPLICATIONS",
                "AN POST-OP COMPLICATIONS",
                "AN POST-OP COMPLICATIONS",
                "AN POST-OP COMPLICATION OTHER",
                "AN POST-OP COMPLICATION CARDIOVASCULAR",
                "AN POST-OP COMPLICATION CARDIOVASCULAR",
            ],
            "CONTEXT_NAME": ["ENCOUNTER"] * 8,
            "Element_abbr": [
                "Cardiovascular",
                "AN Post-op Complications",
                "AN Post-op Complications",
                "AN Post-op Complications",
                "AN Post-op Complications",
                "Other",
                "Cardiovascular",
                "Cardiovascular",
            ],
            "SMRTDTA_ELEM_VALUE": [
                "Arrhythmia",
                "None",
                "None",
                "Death",
                "Death",
                "a made-up note, written once",
                "Arrhythmia",
                "Arrhythmia",
            ],
        }
    ),
    "patient_coding": pl.DataFrame(
        _CODING_ROWS,
        schema=["MRN", "SOURCE_KEY", "SOURCE_NAME", "NAME", "REF_BILL_CODE_SET_NAME", "REF_BILL_CODE"],
        orient="row",
    ),
    "patient_history": pl.DataFrame(_HISTORY_ROWS, schema=["mrn", "diagnosis_code", "dx_name"], orient="row"),
}


#: The synthetic flowsheet archive, `Epic_flowsheets_cleaned.tar.gz`, as the release lays it out (19 CSVs
#: under `flowsheets_cleaned/`; here two). Its items are recorded for a handful of surgeries, below the
#: default thresholds of the `mover_flowsheets` pre-stage, so a run of the registered default spec keeps no
#: measurement; `test_measurements.py` runs a copy of the spec with thresholds for these patients.
HEADER = ",LOG_ID,MRN,FLO_NAME,FLO_DISPLAY_NAME,RECORD_TYPE,RECORDED_TIME,MEAS_VALUE,UNITS"
T0, T1 = "2020-01-02 08:00:00", "2020-01-02 09:00:00"


def _patient_rows(log_id: str, mrn: str, t: str) -> list[list[str]]:
    return [
        [log_id, mrn, " Vital Signs", "SpO2 ", "PRE-OP", t, "98", "%"],
        [log_id, mrn, "Vital Signs", "BP", "PRE-OP", t, "120/80", ""],
        [log_id, mrn, "Vital Signs", "Temp", "PRE-OP", t, "98.6", ""],
        [log_id, mrn, "Vital Signs", "O2 Device", "PRE-OP", t, "Nasal cannula", ""],
        [log_id, mrn, "Complication/Disposition", "OR COMPLICATIONS", "POST-OP", t, "None", ""],
    ]


FLOWSHEETS = {
    # P[0] (subject 1): two surgeries of one stay, so its rows are there twice; P[1] (subject 2) once.
    "flowsheet_part1.csv": _patient_rows("L01", P[0], T0) + _patient_rows("L03", P[1], T0),
    "flowsheet_part2.csv": _patient_rows("L02", P[0], T0)
    + _patient_rows("L02", P[0], T1)
    # A patient who is not in patient_information: no subject, no events.
    + _patient_rows("L98", ORPHAN, T0),
}


def write_flowsheet_archive(fp: Path, flowsheets: dict[str, list[list[str]]] = FLOWSHEETS) -> Path:
    """Write a synthetic `Epic_flowsheets_cleaned.tar.gz` of `flowsheets` (file name -> rows) to `fp`."""
    with tarfile.open(fp, "w:gz") as tar:
        for name, rows in flowsheets.items():
            data = "\n".join([HEADER] + [",".join([str(i), *r]) for i, r in enumerate(rows)]).encode()
            info = tarfile.TarInfo(f"{fs.FOLDER_NAME}/{name}")
            info.size = len(data)
            tar.addfile(info, io.BytesIO(data))
    return fp


def write_synthetic_input(root: Path) -> None:
    """The synthetic raw tables, as CSV files under `root` (the layout of the release's EMR folder)."""
    root.mkdir(parents=True, exist_ok=True)
    for name, table in TABLES.items():
        table.write_csv(root / f"{name}.csv")


@pytest.fixture(scope="session")
def raw_dir(tmp_path_factory) -> Path:
    """The EMR folder of the synthetic release, with the flowsheet archive next to its EPIC_EMR folder."""
    root = tmp_path_factory.mktemp("raw")
    raw = root / "EPIC_EMR" / "EMR"
    write_synthetic_input(raw)
    write_flowsheet_archive(root / fs.ARCHIVE_NAME)
    return raw
