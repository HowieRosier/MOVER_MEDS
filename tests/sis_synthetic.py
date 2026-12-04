"""A tiny, fully synthetic release shaped like MOVER's SIS EMR, for the `MOVER_SIS` tests.

The tables have the file names and headers of the `EMR` folder of `sis_emr.tar.gz` and the quirks the spec
handles: `\\N` as the missing value, two time layouts (both within `patient_observations`), wide tables with
empty cells, a surgery id that a spreadsheet wrote in scientific notation in `patient_information` and
`patient_medication` (with 3 significant digits) and in `patient_ventilator` (with 6), while the other tables
carry it intact; a drug name with two blanks in it, an infusion with an end, fluids recorded both as intake
and as medication, intake and output volumes of 0, a free-text procedure with line breaks, a padded sex, an
age of 0 and one above 100, artefacts (a heart rate of 0, a negative arterial pressure), exact duplicate rows,
a value far outside the operating-room window, and rows of a surgery that is not in `patient_information`.
Every value is made up; none comes from the real dataset.

Subject ids are the ranks of the surgeries' intact ids: `P[n]` below is subject `n + 1`. `P[0]` is the id a
spreadsheet rewrote (`P0_SCI` in `patient_information`); it sorts first. `ORPHAN` is in no surgery row.
"""

from pathlib import Path

import polars as pl

#: Twelve surgeries, so that each of the train, tuning and held-out splits gets at least one subject.
P = ["1234567890123456", *(f"a{i:015x}" for i in range(1, 12))]
N_SUBJECTS = len(P)
#: `P[0]` as a spreadsheet writes it with 3 and with 6 significant digits.
P0_SCI, P0_SCI6 = "1.23E+15", "1.23457E+15"
#: An id that `patient_information` does not have: its rows are not converted.
ORPHAN = "f" * 16
#: The raw version the spec stamps (`sources.dataset_version`).
RAW_VERSION = "sis_emr-2023-02-23"
N = "\\N"


def _info(pid, age, ht, wt, sex, day, proc):
    """A surgery on 2016-03-`day`: in the OR 08:00-12:00, the surgery 08:30-11:30."""
    return [
        pid,
        age,
        ht,
        wt,
        sex,
        f"3/{day}/16 8:00",
        f"3/{day}/16 12:00",
        f"3/{day}/16 8:30",
        f"3/{day}/16 11:30",
        proc,
    ]


_INFO_ROWS = [
    # P[0]: its id rewritten by a spreadsheet; a procedure with two blanks and a line break.
    _info(P0_SCI, "70", "170", "80.5", "F", 4, "CABG  X3\r\nON PUMP"),
    # P[1]: an infant; a sex with blanks around it.
    _info(P[1], "0", "50", "3.5", " M ", 5, "HERNIA REPAIR"),
    # P[2]: an age above 100 (not capped), no height, a weight of 0, no procedure.
    _info(P[2], "101", N, "0", "M", 6, None),
    *[_info(P[i], str(30 + i), "175", "70", "MF"[i % 2], 6 + i, "HERNIA REPAIR") for i in range(3, 12)],
]  # fmt: skip

_OBS_COLUMNS = [
    "SVV", "PAPs", "PAPm", "PAPd", "LAPm", "CO", "Cer_ox_r", "Cer_ox_l", "Temp", "Temp2", "TOF",
    "SBP_FEM", "MAP_FEM", "DBP_FEM", "ICPm", "SBP_ART", "MAP_ART", "DBP_ART", "CVPm",
]  # fmt: skip


def _obs(pid, time, **values):
    """A row of patient_observations: the given columns; `\\N` in Temp, Temp2 and TOF, the rest empty."""
    filled = {c: (N if c in ("Temp", "Temp2", "TOF") else None) for c in _OBS_COLUMNS}
    return {"PID": pid, "Obs_time": time, **filled, **values}


_VENT_COLUMNS = [
    "Agent_Fi",
    "Agent_Et",
    "ETC02",
    "FIC02",
    "TV",
    "RR",
    "PEEP",
    "PIP",
    "FIN20",
    "ETN20",
    "FI02",
    "ET02",
]


def _vent(pid, time, agent, values):
    return {"PID": pid, "Obs_time": time, "Agent": agent, **dict(zip(_VENT_COLUMNS, values, strict=True))}


TABLES: dict[str, pl.DataFrame] = {
    "patient_information": pl.DataFrame(
        _INFO_ROWS,
        schema=[
            "PID",
            "Age",
            "Ht",
            "Wt",
            "Gender",
            "OR_start",
            "OR_end",
            "Surgery_start",
            "Surgery_end",
            "Procedure",
        ],
        orient="row",
    ),
    "patient_medication": pl.DataFrame(
        [
            # P[0], in scientific notation as in patient_information: a bolus, an infusion with an end and a
            # fluid that patient_input_output records too.
            [P0_SCI, "3/4/16 8:05", N, "100", "Fentanyl", "mcg"],
            [P0_SCI, "3/4/16 8:10", "3/4/16 9:30", "500000", "Propofol  drip", "mcg"],
            [P0_SCI, "3/4/16 9:00", "3/4/16 10:00", "600", "Plasmalyte", "mL"],
            # P[1]: an exact duplicate row (one event).
            [P[1], "3/5/16 8:15", N, "2000", "Cefazolin", "mg"],
            [P[1], "3/5/16 8:15", N, "2000", "Cefazolin", "mg"],
            [ORPHAN, "3/5/16 8:15", N, "2000", "Cefazolin", "mg"],
        ],
        schema=["PID", "Start_time", "End_time", "Dose", "Drug_name", "Drug_units"],
        orient="row",
    ),
    "patient_labs": pl.DataFrame(
        [
            # The intact id. BE is never negative in the release.
            [P[0], "2016-03-04 09:00:00", "139", "3.9", "4.5", "145", "7.37", "40", "164", "2", "23", "10"],
            [P[0], "2016-03-04 10:00:00", N, N, N, "150", N, N, N, N, N, N],
        ],
        schema=["PID", "Obs_time", "Na", "K", "Ca", "Gluc", "Ph", "PCO2", "PO2", "BE", "HCO3", "HgB"],
        orient="row",
    ),
    "patient_input_output": pl.DataFrame(
        [
            [P[0], "Plasmalyte", "600", "2016-03-04 10:00:00"],
            [P[0], "Urine", "-100", "2016-03-04 11:00:00"],
            # A volume of 0 takes the direction of the type's other volumes.
            [P[0], "Urine", "0", "2016-03-04 11:30:00"],
            [P[0], "Ebl", "-50", "2016-03-04 11:00:00"],
            # A type with a volume of 0 only: no direction.
            [P[1], "Cell saver blood", "0", "2016-03-05 09:00:00"],
        ],
        schema=["PID", "Type", "Volume", "IO_datetime"],
        orient="row",
    ),
    "patient_vitals": pl.DataFrame(
        [
            # HRe of 0 (a lost ECG signal) is kept.
            [P[0], "2016-03-04 08:01:00", "0", "75", N, N, N, "99"],
            [P[0], "2016-03-04 08:02:00", "76", "76", "120", "80", "60", "98"],
            # A value a year before the surgery (far outside the operating-room window): kept.
            [P[3], "2015-03-09 08:01:00", "80", "80", N, N, N, "97"],
            [ORPHAN, "2016-03-04 08:01:00", "80", "80", N, N, N, "97"],
        ],
        schema=["PID", "Obs_time", "HRe", "HRp", "nSBP", "nMAP", "nDBP", "SP02"],
        orient="row",
    ),
    "patient_observations": pl.DataFrame(
        [
            _obs(P[0], "2016-03-04 08:05:00", SBP_ART="-20", MAP_ART="85", DBP_ART=N, Temp="36.1"),
            # The same row twice (one event per value).
            _obs(P[0], "2016-03-04 08:06:00", MAP_ART="86"),
            _obs(P[0], "2016-03-04 08:06:00", MAP_ART="86"),
            # Cardiac output, in the other time layout.
            _obs(P[0], "3/4/16 8:07", CO="4.2"),
            _obs(P[1], "2016-03-05 08:30:00", TOF="4", CVPm="-3"),
        ]
    ),
    "patient_ventilator": pl.DataFrame(
        [
            # P[0] in scientific notation with 6 significant digits.
            _vent(
                P0_SCI6,
                "3/4/16 8:20",
                "S",
                ["2.0", "1.8", "35.5", "0", "450", "12", "5", "20", "0", "0", "50", "45"],
            ),
            # No volatile agent: Agent_Fi and Agent_Et are missing; ETCO2 of 0 before intubation.
            _vent(P[1], "3/5/16 8:05", "N", [N, N, "0", "0", N, N, "0", "0", "0", "0", "21", "20"]),
        ]
    ),
    "patient_a_line": pl.DataFrame(
        [
            [P[0], "2016-03-04 08:15:00", "radial", "left"],
            [P[1], "2016-03-05 08:20:00", "unknown", "unknown"],
        ],
        schema=["PID", "PlacementTime", "Location", "Laterality"],
        orient="row",
    ),
    "patient_procedure_events": pl.DataFrame(
        [
            [P[0], "2016-03-04 08:12:00", "Intubation"],
            [P[0], "2016-03-04 11:40:00", "Extubation"],
            [P[0], "2016-03-04 11:40:00", "Extubation"],
            [P[2], "2016-03-06 08:12:00", "LMA"],
        ],
        schema=["PID", "Event_time", "Event_name"],
        orient="row",
    ),
}


def write_sis_input(root: Path) -> Path:
    """The synthetic raw tables, as CSV files under `root` (the layout of the archive's EMR folder)."""
    root.mkdir(parents=True, exist_ok=True)
    for name, table in TABLES.items():
        table.write_csv(root / f"{name}.csv")
    return root
