"""The ``mover_side_tables`` pre-stage: the small side tables the MESSY config joins.

The MESSY config (`event_configs.yaml`) reads the raw MOVER tables as they are and turns their rows
into events. What it needs beyond that cannot be computed row by row, and MESSY cannot reduce a table over
its own rows (self-joins are rejected, and its expression language has no aggregates), so this stage
computes it and the config joins the results back:

- The ids a spreadsheet rewrote. Some `MRN` and `LOG_ID` values of the release are written in scientific
  notation (`1.23E+15`) in some tables and intact in others; the stage maps each such spelling to its
  intact id (`MOVER_MEDS.ids`). The two side tables below are keyed on the ids as each table spells them
  and carry the repaired ids, so the config joins the raw columns unchanged.
- `subjects`: one row per spelling of a patient id of the tables the config reads whose patient is in
  `patient_information`, the table that defines MOVER's cohort (one row per surgery). MOVER identifies a
  patient by `MRN`, a string, and MEDS needs an integer `subject_id`: the patient's rank in the sorted list
  of the (repaired) MRNs of that table, so the ids do not depend on row order or on a hash function, and
  all spellings of one patient get the same one. The same row carries the two inputs of `MEDS_BIRTH`,
  which is a fact about the patient while MOVER records an age on every surgery row: the patient's first
  hospital admission and the age recorded on it. A row of another table whose patient is not in
  `patient_information` gets no `subject_id` from the join and MEDS-Extract leaves it out: such a patient
  has no demographics and no hospital stay, and would otherwise be a subject without a single event
  whenever its rows carry no usable time. The stage logs how many rows and patients that is, and how many
  rows it kept by repairing their patient id.
- `surgeries`: one row per (`LOG_ID`, `MRN`) as `patient_information`, `patient_visit` and
  `patient_post_op_complications` spell them, with the repaired `LOG_ID` (the config's `operation_id`) and
  the hospital stay of the surgery (its admission and discharge time as `patient_information` writes
  them): the two tables without a time of their own are placed at the discharge of that stay.
- `lab_names` and `medication_names`: one name per lab code and per medication id. MOVER writes the
  name on every row and some codes carry several spellings; a code gets its most frequent name, so
  that `metadata/codes.parquet` has one description per code.

With the option `with_billing`, which the opt-in spec `MOVER_with_billing` sets, it also reads the two tables
without a time that the default spec leaves out (`BILLING_TABLES`), adds their spellings of patient ids to
`subjects`, and writes their side tables:

- `billing_code_names`: one description per ICD-10-CM and ICD-10-PCS code of `patient_coding`, its most
  frequent `NAME` but the spreadsheet error `#NAME?`. The CPT and HCPCS codes get none: their `NAME` is a
  revenue centre, not the code's description, and CPT's own descriptions are licensed.
- `history_names`: one description per ICD-9-CM code of `patient_history`, its most frequent `dx_name`.

Their events are placed at the end of the patient's hospital record, the last discharge, which is the
`record_end` of `subjects` (`build_record_ends`); every run writes it.

It also checks the facts about the release that the config relies on, and stops the run when one does
not hold:

- The config emits the events of a hospital stay once per surgery row and lets MEDS-Extract merge the
  identical ones, so the rows of one stay must agree on its discharge and a patient's stays must not
  overlap. The stage logs how many stays break this and stops when that is more than
  `MAX_INCONSISTENT_STAYS` of the stays (`check_stays`).
- The two tables without a time find the stay of their surgery in `surgeries`, which takes the smallest
  admission and discharge time of the surgery's rows as text. That is the surgery's stay only as long as
  every surgery names one stay (`check_surgeries`).
- A patient id in scientific notation stands for one patient (`MOVER_MEDS.ids.resolve_ids`).
- The config compares two columns with fixed values as they are recorded (`COMPARED_AS_RECORDED`), so
  their values must not carry blanks around them (`count_padded_values`).

And it logs, per time column the config reads (`TIME_COLUMNS`), how many values lie after the release date
(`RELEASE_END`): the config treats such a time as missing, so the event it would time is not emitted
(`count_after_release`).

It runs as a MEDS-Extract pre-stage, which the spec declares::

    etl:
      pre_stages:
        - mover_side_tables

``meds-extract-run`` runs it before ``convert_to_parquet``. It reads the raw tables from the run's
``input_dir`` and writes the side tables into its own output directory, which ``convert_to_parquet``
searches before ``input_dir``. The raw release is never modified and no event table is rewritten.
"""

from __future__ import annotations

import logging
import os
from datetime import datetime
from pathlib import Path

import polars as pl
from MEDS_transforms.stages import Stage

from .ids import KINDS, SCIENTIFIC, resolve_ids

logger = logging.getLogger(__name__)

STAGE_NAME = "mover_side_tables"

#: The table that defines the cohort and holds the hospital stays, one row per surgery.
STAY_TABLE = "patient_information"

#: The other raw tables the config reads (file names without `.csv`) and the name of their patient
#: column. `patient_visit` spells it in lower case.
OTHER_TABLES = {
    "patient_labs": "MRN",
    "patient_medications": "MRN",
    "patient_lda": "MRN",
    "patient_procedure events": "MRN",
    "patient_visit": "mrn",
    "patient_post_op_complications": "MRN",
}

#: The raw tables only the opt-in spec `MOVER_with_billing` reads (option `with_billing`), and the name of
#: their patient column. They have no time and no surgery: their events sit at the patient's `record_end`.
BILLING_TABLES = {
    "patient_coding": "MRN",
    "patient_history": "mrn",
}

#: The value a spreadsheet wrote for some `NAME`s of `patient_coding` (a formula error): no name.
SPREADSHEET_ERROR = "#NAME?"

#: The code sets of `patient_coding` whose `NAME` describes the code. The CPT and HCPCS rows have no code set
#: name, and their `NAME` is a revenue centre.
DESCRIBED_CODE_SETS = ("ICD-10-CM", "ICD-10-PCS")

#: The side table of the surgeries and the raw tables that join it, with their patient column.
SURGERY_TABLE = "surgeries"
SURGERY_TABLES = {STAY_TABLE: "MRN", "patient_visit": "mrn", "patient_post_op_complications": "MRN"}

#: The layout of the times of `patient_information` (two-digit years).
STAY_TIME_FORMAT = "%m/%d/%y %H:%M"

#: The end of the release date, `EPIC_EMR-2024-01-20` (the date of the archive). No event can have been
#: observed later: the config treats a later time as missing, with this literal in every time column it reads.
RELEASE_END = datetime(2024, 1, 20, 23, 59, 59)

#: Raw table -> {time column: its layout}: every time column the config parses. `patient_visit` and
#: `patient_post_op_complications` have no time of their own; they read the stay times of
#: `patient_information` through a join.
TIME_COLUMNS = {
    STAY_TABLE: dict.fromkeys(
        [
            "HOSP_ADMSN_TIME",
            "HOSP_DISCH_TIME",
            "IN_OR_DTTM",
            "OUT_OR_DTTM",
            "AN_START_DATETIME",
            "AN_STOP_DATETIME",
            "SURGERY_DATE",
        ],
        STAY_TIME_FORMAT,
    ),
    "patient_labs": {"Collection Datetime": "%Y-%m-%d %H:%M:%S"},
    "patient_medications": dict.fromkeys(
        ("ORDERING_DATE", "START_DATE", "END_DATE", "MED_ACTION_TIME"), "%Y-%m-%d %H:%M:%S"
    ),
    "patient_lda": {"placement_instant": STAY_TIME_FORMAT, "removal_instant": STAY_TIME_FORMAT},
    "patient_procedure events": {"EVENT_TIME": STAY_TIME_FORMAT},
}

#: Side table name -> (raw table, code column, name column); the side table keeps the code column's name
#: (the config joins on it) and calls the chosen name `description`.
NAME_TABLES = {
    "lab_names": ("patient_labs", "Lab Code", "Lab Name"),
    "medication_names": ("patient_medications", "MEDICATION_ID", "MEDICATION_NM"),
}

#: The same for the tables of `BILLING_TABLES` (option `with_billing`). A billing code is a code of a code
#: set: the side table is keyed on both.
BILLING_NAME_TABLES = {
    "billing_code_names": ("patient_coding", ["REF_BILL_CODE_SET_NAME", "REF_BILL_CODE"], "NAME"),
    "history_names": ("patient_history", "diagnosis_code", "dx_name"),
}

#: The run stops when more than this share of the hospital stays break an assumption of the config.
MAX_INCONSISTENT_STAYS = 0.001

#: Raw table -> the column the config compares with fixed values as recorded: the discharge dispositions
#: that are a death (`Expired`, `Coroner`) and the complication element that is a free-text note
#: (`Other`).
COMPARED_AS_RECORDED = {
    "patient_information": "DISCH_DISP",
    "patient_post_op_complications": "Element_abbr",
}


def _text(column: str) -> pl.Expr:
    """`column` as stripped text, with blank values as null."""
    stripped = pl.col(column).cast(pl.String).str.strip_chars()
    return pl.when(stripped.str.len_chars() > 0).then(stripped)


def build_subject_ids(cohort: pl.LazyFrame, spellings: pl.LazyFrame) -> pl.LazyFrame:
    """Number the patients: `subject_id` is the 1-based rank of the repaired `MRN` in sorted order.

    Args:
        cohort: A frame with a text column `MRN`: the repaired patient ids of `patient_information`, in any
            order, with repeats.
        spellings: A frame with the text columns `MRN` and `repaired_MRN`: the patient ids as the tables
            the config reads spell them, and the ids they stand for (`MOVER_MEDS.ids`), with repeats.

    Returns:
        A frame of `MRN` (a spelling), `repaired_MRN` and `subject_id`, one row per distinct non-blank
        spelling whose patient is in `cohort`, sorted by `subject_id` and spelling.

    Examples:
        >>> cohort = pl.LazyFrame({"MRN": ["b", "a", "b", None, " ", "c"]})
        >>> spellings = pl.LazyFrame({
        ...     "MRN": ["a", "b", "c", "c", "x", "z"],
        ...     "repaired_MRN": ["a", "b", "c", "c", "b", "z"],
        ... })
        >>> build_subject_ids(cohort, spellings).collect()
        shape: (4, 3)
        ┌─────┬──────────────┬────────────┐
        │ MRN ┆ repaired_MRN ┆ subject_id │
        │ --- ┆ ---          ┆ ---        │
        │ str ┆ str          ┆ i64        │
        ╞═════╪══════════════╪════════════╡
        │ a   ┆ a            ┆ 1          │
        │ b   ┆ b            ┆ 2          │
        │ x   ┆ b            ┆ 2          │
        │ c   ┆ c            ┆ 3          │
        └─────┴──────────────┴────────────┘

        `x` is another spelling of patient `b`; `z` is not in the cohort.
    """
    ranks = (
        cohort.select(_text("MRN").alias("repaired_MRN"))
        .drop_nulls()
        .unique()
        .sort("repaired_MRN")
        .with_row_index("subject_id", offset=1)
        .select("repaired_MRN", pl.col("subject_id").cast(pl.Int64))
    )
    return (
        spellings.select(_text("MRN").alias("MRN"), _text("repaired_MRN").alias("repaired_MRN"))
        .drop_nulls()
        .unique()
        .join(ranks, on="repaired_MRN", how="inner")
        .sort("subject_id", "MRN")
    )


def build_record_ends(stays: pl.LazyFrame) -> pl.LazyFrame:
    """The end of each patient's hospital record: the last discharge, or a surgery's last event if later.

    Args:
        stays: The raw `patient_information` table (columns read as text), with its ids repaired.

    Returns:
        A frame of `MRN` and `record_end` (a datetime, or null), one row per patient with an id.

    `record_end` is the latest discharge of a stay the config emits (both ends by the release date, the
    admission no later than the discharge), or the latest event of a surgery of the patient where that is
    later: the config times a surgery without an operating-room or anesthesia time at 23:59:59 of its date,
    which can be after a discharge on the same day. It is null when an admission or a discharge time of
    the patient lies after the last discharge: a later stay without a usable discharge, whose records would
    otherwise sit before that stay. The opt-in spec places the records without a time and without a stay,
    billing codes and the diagnosis history, there, so that they are never before anything the release
    times in `patient_information`.

    Examples:
        >>> info = pl.LazyFrame({
        ...     "MRN": ["a", "a", "a", "b", "c", "c", "d", "e"],
        ...     "HOSP_ADMSN_TIME": [
        ...         "1/2/20 8:05", "1/2/20 8:05", "3/1/21 9:00", "5/6/22 9:00", "7/1/22 6:00", "8/1/22 7:00",
        ...         "9/1/22 7:00", "1/1/20 8:00",
        ...     ],
        ...     "HOSP_DISCH_TIME": [
        ...         "1/9/20 12:30", "1/9/20 12:30", "3/4/21 10:00", "5/5/22 9:00", "7/5/22 7:00", None,
        ...         "3/14/58 17:46", "1/3/20 8:00",
        ...     ],
        ...     "IN_OR_DTTM": ["1/2/20 9:00", None, "3/2/21 9:00", None, None, None, None, None],
        ...     "OUT_OR_DTTM": ["1/2/20 11:00", None, "3/2/21 10:00", None, None, None, None, None],
        ...     "AN_START_DATETIME": [None] * 8,
        ...     "AN_STOP_DATETIME": [None] * 8,
        ...     "SURGERY_DATE": [
        ...         "1/2/20 0:00", "1/9/20 0:00", "3/2/21 0:00", None, None, None, None, "1/3/20 0:00",
        ...     ],
        ... })
        >>> build_record_ends(info).collect()
        shape: (5, 2)
        ┌─────┬─────────────────────┐
        │ MRN ┆ record_end          │
        │ --- ┆ ---                 │
        │ str ┆ datetime[μs]        │
        ╞═════╪═════════════════════╡
        │ a   ┆ 2021-03-04 10:00:00 │
        │ b   ┆ null                │
        │ c   ┆ null                │
        │ d   ┆ null                │
        │ e   ┆ 2020-01-03 23:59:59 │
        └─────┴─────────────────────┘

        Patient `a`'s last stay ends last; `b`'s only stay ends before it starts; `c`'s second stay has no
        discharge time; `d`'s only discharge lies after the release date; `e`'s surgery has only its date,
        the day of the discharge, and sits at the end of that day.
    """

    def parsed(column: str) -> pl.Expr:
        time = _text(column).str.to_datetime(STAY_TIME_FORMAT, time_unit="us")
        return pl.when(time <= RELEASE_END).then(time)

    adm, disch = parsed("HOSP_ADMSN_TIME"), parsed("HOSP_DISCH_TIME")
    surgery = pl.coalesce(
        parsed("IN_OR_DTTM"),
        parsed("AN_START_DATETIME"),
        parsed("SURGERY_DATE").dt.replace(hour=23, minute=59, second=59),
    )
    surgery_end = pl.max_horizontal(surgery, parsed("OUT_OR_DTTM"), parsed("AN_STOP_DATETIME"))
    return (
        stays.select(
            _text("MRN").alias("MRN"), adm.alias("_adm"), disch.alias("_disch"), surgery_end.alias("_op")
        )
        .drop_nulls("MRN")
        .group_by("MRN")
        .agg(
            pl.when(pl.col("_disch") >= pl.col("_adm")).then(pl.col("_disch")).max().alias("_last"),
            pl.max_horizontal(pl.col("_adm").max(), pl.col("_disch").max()).alias("_latest"),
            pl.col("_op").max().alias("_op"),
        )
        .select(
            "MRN",
            pl.when(pl.col("_last") >= pl.col("_latest"))
            .then(pl.max_horizontal("_last", "_op"))
            .alias("record_end"),
        )
        .sort("MRN")
    )


def build_first_admissions(stays: pl.LazyFrame) -> pl.LazyFrame:
    """Reduce `patient_information` to the first admission with an age, one row per patient.

    Args:
        stays: The raw `patient_information` table (columns read as text).

    Returns:
        A frame of `MRN`, `first_admission` (a datetime) and `age_at_first_admission` (years), one row
        per patient who has at least one row with an admission time and an age.

    `BIRTH_DATE` holds no date: it is the patient's age in whole years, capped at 90 by the dataset
    authors. Age rises with time, so the earliest admission that has an age gives the birth estimate
    least affected by the cap; where the rows of that admission differ, the smallest age is taken,
    which does not depend on row order. The config places `MEDS_BIRTH` at the admission minus the age
    plus half a year (the middle of the year of age). An admission after the release date
    (`RELEASE_END`) is missing to the config, so it dates no birth either.

    Examples:
        >>> info = pl.LazyFrame({
        ...     "MRN": ["a", "a", "a", "b", "c", "d"],
        ...     "HOSP_ADMSN_TIME": [
        ...         "3/9/21 8:00", "1/2/20 8:05", "1/2/20 8:05", "5/6/22 9:00", None, "3/14/58 4:00",
        ...     ],
        ...     "BIRTH_DATE": ["71", "70", "69", None, "55", "40"],
        ... })
        >>> build_first_admissions(info).collect()
        shape: (1, 3)
        ┌─────┬─────────────────────┬────────────────────────┐
        │ MRN ┆ first_admission     ┆ age_at_first_admission │
        │ --- ┆ ---                 ┆ ---                    │
        │ str ┆ datetime[μs]        ┆ f64                    │
        ╞═════╪═════════════════════╪════════════════════════╡
        │ a   ┆ 2020-01-02 08:05:00 ┆ 69.0                   │
        └─────┴─────────────────────┴────────────────────────┘

        Patient `a` takes the earlier admission and, of its two ages, the smaller; `b` has no age, `c` no
        admission time and `d` only one in 2058, after the release date, so none of them has a row.
    """
    return (
        stays.select(
            _text("MRN").alias("MRN"),
            _text("HOSP_ADMSN_TIME")
            .str.to_datetime(STAY_TIME_FORMAT, time_unit="us")
            .alias("first_admission"),
            _text("BIRTH_DATE").cast(pl.Float64).alias("age_at_first_admission"),
        )
        .filter(pl.col("first_admission") <= RELEASE_END)
        .drop_nulls()
        .sort("MRN", "first_admission", "age_at_first_admission")
        .unique("MRN", keep="first", maintain_order=True)
    )


def count_ids(rows: pl.LazyFrame, mrn_column: str) -> pl.LazyFrame:
    """The ids of the rows of a raw table, as it writes them: one row per (`LOG_ID`, `MRN`).

    Args:
        rows: A raw table (columns read as text).
        mrn_column: Its patient column.

    Returns:
        A frame of `LOG_ID`, `MRN` (stripped; null where blank) and `rows`, the number of rows with them.

    Examples:
        >>> rows = pl.LazyFrame({"LOG_ID": ["L1", "L1", "L2", None], "mrn": ["a", "a ", "1.23E+15", "a"]})
        >>> count_ids(rows, "mrn").sort("LOG_ID", nulls_last=True).collect().rows()
        [('L1', 'a', 2), ('L2', '1.23E+15', 1), (None, 'a', 1)]
    """
    return rows.group_by(_text("LOG_ID").alias("LOG_ID"), _text(mrn_column).alias("MRN")).agg(
        pl.len().cast(pl.Int64).alias("rows")
    )


def build_surgeries(spellings: pl.LazyFrame, stays: pl.LazyFrame) -> pl.LazyFrame:
    """The repaired `LOG_ID` and the hospital stay of each surgery, keyed on the ids as a table spells them.

    Args:
        spellings: A frame with the text columns `LOG_ID`, `MRN`, `repaired_LOG_ID` and `repaired_MRN`: the
            ids of the rows of the tables that join the result, as they spell them, and repaired
            (`MOVER_MEDS.ids.resolve_ids`), with repeats.
        stays: `patient_information` with its ids repaired (columns read as text).

    Returns:
        A frame of `LOG_ID` and `MRN` (the spellings; one row per distinct pair without a null),
        `repaired_LOG_ID`, and `HOSP_ADMSN_TIME` and `HOSP_DISCH_TIME`: the smallest admission and discharge
        time as text over the rows of `stays` of the surgery, a surgery being the repaired `LOG_ID` of the
        repaired `MRN`; null where it has none.

    The config reads the times as `patient_information` writes them. The smallest text of "%m/%d/%y %H:%M"
    times is not the earliest time, so this is the surgery's stay only when all rows of a surgery give the
    same times, which `check_surgeries` checks.

    Examples:
        >>> stays = pl.LazyFrame({
        ...     "LOG_ID": ["L1", "L1", "L2"],
        ...     "MRN": ["a", "a", "b"],
        ...     "HOSP_ADMSN_TIME": ["1/2/20 8:05", "1/2/20 8:05", "3/4/21 10:00"],
        ...     "HOSP_DISCH_TIME": ["1/9/20 12:30", None, "3/8/21 23:10"],
        ... })
        >>> spellings = pl.LazyFrame({
        ...     "LOG_ID": ["L1", "1.2E+3", "L1", "L9", None],
        ...     "MRN": ["a", "1.2E+5", "c", "a", "a"],
        ...     "repaired_LOG_ID": ["L1", "L2", "L1", "L9", None],
        ...     "repaired_MRN": ["a", "b", "c", "a", "a"],
        ... })
        >>> build_surgeries(spellings, stays).collect().rows()  # doctest: +NORMALIZE_WHITESPACE
        [('1.2E+3', '1.2E+5', 'L2', '3/4/21 10:00', '3/8/21 23:10'),
         ('L1', 'a', 'L1', '1/2/20 8:05', '1/9/20 12:30'),
         ('L1', 'c', 'L1', None, None),
         ('L9', 'a', 'L9', None, None)]

        A spelling in scientific notation finds the stay of its repaired surgery; `L1` of patient `c` and `L9`
        name no surgery of `stays`.
    """
    surgeries = (
        stays.select(
            _text("LOG_ID").alias("repaired_LOG_ID"),
            _text("MRN").alias("repaired_MRN"),
            pl.col("HOSP_ADMSN_TIME").cast(pl.String),
            pl.col("HOSP_DISCH_TIME").cast(pl.String),
        )
        .drop_nulls(["repaired_LOG_ID", "repaired_MRN"])
        .group_by("repaired_LOG_ID", "repaired_MRN")
        .agg(pl.col("HOSP_ADMSN_TIME").min(), pl.col("HOSP_DISCH_TIME").min())
    )
    return (
        spellings.select("LOG_ID", "MRN", "repaired_LOG_ID", "repaired_MRN")
        .drop_nulls(["LOG_ID", "MRN"])
        .unique()
        .join(surgeries, on=["repaired_LOG_ID", "repaired_MRN"], how="left")
        .select("LOG_ID", "MRN", "repaired_LOG_ID", "HOSP_ADMSN_TIME", "HOSP_DISCH_TIME")
        .sort("LOG_ID", "MRN")
    )


def build_names(rows: pl.LazyFrame, code: str | list[str], name: str) -> pl.LazyFrame:
    """Choose one name per code: the most frequent one, the first in sorted order on a tie.

    Args:
        rows: The raw table (columns read as text).
        code: The code column, or the columns that together are the code (e.g. a code set and a code).
        name: The name column.

    Returns:
        A frame of the `code` column(s) (under their own names) and `description`, one row per code that
        has at least one non-blank name, sorted by code.

    Examples:
        >>> rows = pl.LazyFrame({
        ...     "Lab Code": ["2160-0", "2160-0", "2160-0", "718-7", "718-7", "999-9", None],
        ...     "Lab Name": ["Creatinine", "Creatinine [Mass]", "Creatinine", "Hgb", "Hemoglobin", " ", "x"],
        ... })
        >>> build_names(rows, "Lab Code", "Lab Name").collect()
        shape: (2, 2)
        ┌──────────┬─────────────┐
        │ Lab Code ┆ description │
        │ ---      ┆ ---         │
        │ str      ┆ str         │
        ╞══════════╪═════════════╡
        │ 2160-0   ┆ Creatinine  │
        │ 718-7    ┆ Hemoglobin  │
        └──────────┴─────────────┘

        `718-7` has two names once each and takes the first in sorted order; `999-9` has only a blank
        name and the row without a code is ignored, so neither has a row.
    """
    codes = [code] if isinstance(code, str) else list(code)
    return (
        rows.select(*(_text(c).alias(c) for c in codes), _text(name).alias("description"))
        .drop_nulls()
        .group_by(*codes, "description")
        .len()
        .sort([*codes, "len", "description"], descending=[False] * len(codes) + [True, False])
        .unique(codes, keep="first", maintain_order=True)
        .select(*codes, "description")
    )


def build_billing_code_names(rows: pl.LazyFrame) -> pl.LazyFrame:
    """One description per ICD-10 code of `patient_coding`; none for the CPT and HCPCS codes.

    Args:
        rows: The raw `patient_coding` table (columns read as text).

    Returns:
        A frame of `REF_BILL_CODE_SET_NAME`, `REF_BILL_CODE` and `description`: per code of a set of
        `DESCRIBED_CODE_SETS`, its most frequent `NAME` (`build_names`), leaving out `#NAME?`.

    Examples:
        >>> rows = pl.LazyFrame({
        ...     "REF_BILL_CODE_SET_NAME": ["ICD-10-CM", "ICD-10-CM", "ICD-10-PCS", None, "ICD-10-CM"],
        ...     "REF_BILL_CODE": ["D62", "D62", "5A1955Z", "99999", "R11.0"],
        ...     "NAME": ["Posthemorrhagic anemia", "#NAME?", "Ventilation", "A revenue centre", "#NAME?"],
        ... })
        >>> build_billing_code_names(rows).collect().rows()
        [('ICD-10-CM', 'D62', 'Posthemorrhagic anemia'), ('ICD-10-PCS', '5A1955Z', 'Ventilation')]

        The row without a code set (a CPT or HCPCS code) gives no description, and neither does a code whose
        only name is `#NAME?`.
    """
    set_name, code = BILLING_NAME_TABLES["billing_code_names"][1]
    described = rows.filter(_text(set_name).is_in(DESCRIBED_CODE_SETS) & (_text("NAME") != SPREADSHEET_ERROR))
    return build_names(described, [set_name, code], "NAME")


def check_stays(stays: pl.LazyFrame) -> dict[str, int]:
    """Count the hospital stays that break an assumption of the config.

    Args:
        stays: The raw `patient_information` table (columns read as text).

    Returns:
        `stays`: the number of stays, a stay being one patient and one admission time; and how many of
        them have rows that disagree on the discharge time, disposition or length of stay
        (`disagree_on_discharge`), end before they start (`end_before_start`), or start before an
        earlier stay of the patient has ended (`overlap_an_earlier_stay`).

    The config emits the admission, the discharge and the death of a stay from every surgery row of the
    stay and relies on MEDS-Extract merging identical events, so a stay whose rows disagree would get
    two discharges; and a death is read from the discharge disposition, so overlapping stays would put
    a discharge inside another stay.

    Examples:
        >>> info = pl.LazyFrame({
        ...     "MRN": ["a", "a", "a", "b", "b", "c"],
        ...     "HOSP_ADMSN_TIME": [
        ...         "1/2/20 8:05", "1/2/20 8:05", "1/5/20 9:00",
        ...         "3/4/21 10:00", "3/4/21 10:00", "5/6/22 9:00",
        ...     ],
        ...     "HOSP_DISCH_TIME": [
        ...         "1/9/20 12:30", "1/9/20 12:30", "1/6/20 9:00",
        ...         "3/8/21 23:10", "3/9/21 23:10", "5/5/22 9:00",
        ...     ],
        ...     "DISCH_DISP": ["Home Routine"] * 6,
        ...     "LOS": ["7.2", "7.2", "1.0", "4.5", "4.5", "1.0"],
        ... })
        >>> check_stays(info)
        {'stays': 4, 'disagree_on_discharge': 1, 'end_before_start': 1, 'overlap_an_earlier_stay': 1}

        Patient `a`'s second stay starts inside the first; `b`'s rows give two discharge times; `c`'s
        stay ends before it starts.
    """
    rows = stays.select(
        _text("MRN").alias("MRN"),
        _text("HOSP_ADMSN_TIME").str.to_datetime(STAY_TIME_FORMAT, time_unit="us").alias("start"),
        _text("HOSP_DISCH_TIME").str.to_datetime(STAY_TIME_FORMAT, time_unit="us").alias("end"),
        pl.col("DISCH_DISP").cast(pl.String),
        pl.col("LOS").cast(pl.String),
    ).drop_nulls(["MRN", "start"])
    per_stay = (
        rows.group_by("MRN", "start")
        .agg(
            pl.struct("end", "DISCH_DISP", "LOS").n_unique().alias("versions"),
            pl.col("end").min().alias("first_end"),
            pl.col("end").max().alias("end"),
        )
        .sort("MRN", "start")
        .with_columns(pl.col("end").cum_max().shift(1).over("MRN").alias("latest_earlier_end"))
        .collect()
    )
    return {
        "stays": per_stay.height,
        "disagree_on_discharge": int((per_stay["versions"] > 1).sum()),
        "end_before_start": int((per_stay["first_end"] < per_stay["start"]).sum()),
        "overlap_an_earlier_stay": int((per_stay["start"] < per_stay["latest_earlier_end"]).sum()),
    }


def check_surgeries(stays: pl.LazyFrame) -> dict[str, int]:
    """Count the surgeries whose rows name more than one hospital stay.

    Args:
        stays: The raw `patient_information` table (columns read as text).

    Returns:
        `surgeries`: the number of surgeries, a surgery being one `LOG_ID` of one patient;
        `rows_without_an_id`: the rows without a `LOG_ID` (their surgery events get no `operation_id`);
        `on_several_stays`: the surgeries whose rows give more than one admission time or more than
        one discharge time.

    `patient_visit` and `patient_post_op_complications` have no time. The config joins them to
    `patient_information` on `LOG_ID` and `MRN` and takes the smallest admission and discharge time of
    the matching rows, as text (a MESSY join onto several rows must aggregate, and it reads the raw
    column). The smallest text of "%m/%d/%y %H:%M" times is not the earliest time, so this is the
    surgery's stay only when all rows of a surgery give the same times.

    Examples:
        >>> info = pl.LazyFrame({
        ...     "LOG_ID": ["L1", "L1", "L2", "L2", "L3", "L3", None],
        ...     "MRN": ["a", "a", "a", "a", "b", "c", "c"],
        ...     "HOSP_ADMSN_TIME": [
        ...         "1/2/20 8:05", "01/02/20 08:05", "12/30/19 8:00", "1/5/20 9:00",
        ...         "3/4/21 10:00", "3/4/21 10:00", "5/6/22 9:00",
        ...     ],
        ...     "HOSP_DISCH_TIME": [
        ...         "1/9/20 12:30", "1/9/20 12:30", "12/31/19 8:00", "1/6/20 9:00",
        ...         "3/8/21 23:10", None, "5/7/22 9:00",
        ...     ],
        ... })
        >>> check_surgeries(info)
        {'surgeries': 4, 'rows_without_an_id': 1, 'on_several_stays': 1}

        `L1` is on two rows that spell one stay in two ways; `L2` names two stays (and the smaller
        text, "1/5/20 9:00", is the later one); `L3` is one surgery id on the rows of two patients,
        which are two surgeries.
    """
    rows = stays.select(
        _text("LOG_ID").alias("LOG_ID"),
        _text("MRN").alias("MRN"),
        _text("HOSP_ADMSN_TIME").str.to_datetime(STAY_TIME_FORMAT, time_unit="us").alias("start"),
        _text("HOSP_DISCH_TIME").str.to_datetime(STAY_TIME_FORMAT, time_unit="us").alias("end"),
    ).collect()
    per_surgery = (
        rows.drop_nulls(["LOG_ID", "MRN"])
        .group_by("LOG_ID", "MRN")
        .agg(
            pl.col("start").drop_nulls().n_unique().alias("starts"),
            pl.col("end").drop_nulls().n_unique().alias("ends"),
        )
    )
    return {
        "surgeries": per_surgery.height,
        "rows_without_an_id": rows["LOG_ID"].null_count(),
        "on_several_stays": int(((per_surgery["starts"] > 1) | (per_surgery["ends"] > 1)).sum()),
    }


def count_padded_values(rows: pl.LazyFrame, column: str) -> int:
    """Count the values of `column` that have a blank at either end (or are blanks only).

    Args:
        rows: A raw table (columns read as text).
        column: The column.

    Returns:
        The number of rows whose value is not what the config would compare it as after stripping.

    Examples:
        >>> rows = pl.LazyFrame({"DISCH_DISP": ["Expired", "Expired ", " Coroner", "  ", None, "Home"]})
        >>> count_padded_values(rows, "DISCH_DISP")
        3
    """
    value = pl.col(column).cast(pl.String)
    return int(rows.select((value != value.str.strip_chars()).sum()).collect().item())


def count_after_release(rows: pl.LazyFrame, columns: dict[str, str]) -> dict[str, int]:
    """Count, per time column, the values after the release date, which the config treats as missing.

    Args:
        rows: A raw table (columns read as text).
        columns: Its time columns and their layouts, as in `TIME_COLUMNS`.

    Returns:
        Per column, the number of values that parse, in the column's layout, to a time after `RELEASE_END`.

    Examples:
        >>> rows = pl.LazyFrame({
        ...     "placed": ["1/2/20 9:30", "1/2/20 9:40", None, "1/3/20 0:00"],
        ...     "removed": ["3/14/58 17:46", "1/20/24 23:59", "1/21/24 0:00", None],
        ... })
        >>> count_after_release(rows, {"placed": "%m/%d/%y %H:%M", "removed": "%m/%d/%y %H:%M"})
        {'placed': 0, 'removed': 2}

        The two-digit year 58 is 2058; a time on the release date itself is kept.
    """
    parsed = {
        c: pl.col(c).cast(pl.String).str.to_datetime(layout, time_unit="us", strict=False)
        for c, layout in columns.items()
    }
    counts = rows.select((t > RELEASE_END).sum().alias(c) for c, t in parsed.items()).collect()
    return {c: int(counts[c].item()) for c in columns}


def count_rows_outside_cohort(ids: pl.LazyFrame, subjects: pl.DataFrame) -> dict[str, int]:
    """Count the rows of a table whose patient is not a subject, and those kept by repairing their MRN.

    Args:
        ids: The patient ids of one raw table: `MRN` as written, `repaired_MRN`
            (`MOVER_MEDS.ids.resolve_ids`) and `rows`, the number of rows with them.
        subjects: The `subjects` side table.

    Returns:
        `rows`: the number of rows; `rows_with_a_repaired_mrn`: the rows whose MRN is written in scientific
        notation and was repaired to a patient of the cohort (they are converted);
        `rows_outside`: the rows whose MRN is blank or names no patient of the cohort (they are not
        converted); `patients_outside`: the distinct (repaired) MRNs on them;
        `rows_outside_in_scientific_notation`: the rows among them whose MRN is in scientific notation and
        could not be repaired.

    Examples:
        >>> subjects = pl.DataFrame({"MRN": ["a", "b", "1.2E+15"], "repaired_MRN": ["a", "b", "b"]})
        >>> ids = pl.LazyFrame({
        ...     "MRN": ["a", "c", "d", None, "b", "1.2E+15", "1.20E+15", "9.9E+15"],
        ...     "repaired_MRN": ["a", "c", "d", None, "b", "b", "c", "9.9E+15"],
        ...     "rows": [3, 2, 1, 1, 1, 4, 1, 2],
        ... })
        >>> count_rows_outside_cohort(ids, subjects)  # doctest: +NORMALIZE_WHITESPACE
        {'rows': 15, 'rows_with_a_repaired_mrn': 4, 'rows_outside': 7, 'patients_outside': 3,
         'rows_outside_in_scientific_notation': 2}

        `1.20E+15` is repaired, to patient `c`, who is not in the cohort; `9.9E+15` could not be repaired.
    """
    rows = (
        ids.select("MRN", "repaired_MRN", "rows")
        .join(subjects.lazy().select("MRN", pl.col("repaired_MRN").alias("subject")), on="MRN", how="left")
        .with_columns(
            pl.col("subject").is_null().alias("outside"),
            (pl.col("MRN").str.contains(SCIENTIFIC.pattern) & (pl.col("MRN") == pl.col("repaired_MRN")))
            .fill_null(False)
            .alias("unrepaired"),
        )
    )
    counts = rows.select(
        pl.col("rows").sum().alias("rows"),
        pl.col("rows").filter(pl.col("MRN") != pl.col("subject")).sum().alias("rows_with_a_repaired_mrn"),
        pl.col("rows").filter("outside").sum().alias("rows_outside"),
        pl.col("repaired_MRN").filter("outside").drop_nulls().n_unique().alias("patients_outside"),
        pl.col("rows")
        .filter(pl.col("outside") & pl.col("unrepaired"))
        .sum()
        .alias("rows_outside_in_scientific_notation"),
    ).collect()
    return {k: int(v) for k, v in counts.row(0, named=True).items()}


def count_rows_without_record_end(ids: pl.LazyFrame, subjects: pl.DataFrame) -> dict[str, int]:
    """Count the rows of a table whose patient is a subject without a `record_end`.

    Args:
        ids: The patient ids of one raw table: `MRN` as written and `rows`, the number of rows with it.
        subjects: The `subjects` side table, with `record_end`.

    Returns:
        `rows_without_record_end`: the rows of subjects whose `record_end` is null (an event placed there
        has no time and is not emitted); `patients_without_record_end`: the distinct patients on them.

    Examples:
        >>> subjects = pl.DataFrame({
        ...     "MRN": ["a", "1.0E+15", "b"], "repaired_MRN": ["a", "a", "b"], "record_end": [None, None, 1],
        ... })
        >>> ids = pl.LazyFrame({"MRN": ["a", "1.0E+15", "b", "c"], "rows": [2, 1, 4, 1]})
        >>> count_rows_without_record_end(ids, subjects)
        {'rows_without_record_end': 3, 'patients_without_record_end': 1}
    """
    ended = subjects.lazy().filter(pl.col("record_end").is_null()).select("MRN", "repaired_MRN")
    counts = (
        ids.select("MRN", "rows")
        .join(ended, on="MRN")
        .select(
            pl.col("rows").sum().alias("rows_without_record_end"),
            pl.col("repaired_MRN").n_unique().alias("patients_without_record_end"),
        )
        .collect()
    )
    return {k: int(v or 0) for k, v in counts.row(0, named=True).items()}


def _shown(counts: dict[str, int]) -> dict[str, int | str]:
    """`counts` for a log line: counts from 1 to 19 are not given as numbers (a log may be shared)."""
    return {k: (v if v == 0 or v >= 20 else "fewer than 20") for k, v in counts.items()}


def _scan(raw_input_dir: Path, table: str) -> pl.LazyFrame:
    """The raw table `table` of the release in `raw_input_dir`, every column as text."""
    candidates = [raw_input_dir / f"{table}{suffix}" for suffix in (".csv", ".csv.gz")]
    found = [fp for fp in candidates if fp.exists()]
    if not found:
        raise FileNotFoundError(
            f"No {table}.csv under {raw_input_dir}. Expected the EMR folder of MOVER's EPIC release "
            "(EPIC_EMR.tar.gz, unpacked): point input_dir at it."
        )
    return pl.scan_csv(found[0], infer_schema=False)


def _write(table: pl.DataFrame, out: Path) -> Path:
    """Write `table` to `out` atomically, so a rerun gives the same file."""
    tmp = out.with_name(f".{out.name}.tmp")
    table.write_parquet(tmp)
    os.replace(tmp, out)
    return out


def write_side_tables(raw_input_dir: Path, output_dir: Path, with_billing: bool = False) -> list[Path]:
    """Write the side tables of the release in `raw_input_dir` to `output_dir`.

    Args:
        raw_input_dir: The EMR folder of MOVER's EPIC release, as unpacked.
        output_dir: Where to write `subjects.parquet`, `surgeries.parquet`, `lab_names.parquet` and
            `medication_names.parquet`; created if needed.
        with_billing: Also read `patient_coding` and `patient_history` (`BILLING_TABLES`), for the opt-in
            spec `MOVER_with_billing`: add their spellings of patient ids to `subjects`, and write
            `billing_code_names.parquet` and `history_names.parquet`.

    Returns:
        The written files.

    Raises:
        FileNotFoundError: If a raw table the config reads is not present in `raw_input_dir`.
        ValueError: If the release breaks a fact the config relies on: a patient id in scientific notation
            stands for more than one patient (`MOVER_MEDS.ids.resolve_ids`), more than
            `MAX_INCONSISTENT_STAYS` of the hospital stays are inconsistent (`check_stays`), a surgery names
            more than one stay (`check_surgeries`), or a column the config compares as recorded has blanks
            around its values (`count_padded_values`).
    """
    raw_input_dir, output_dir = Path(raw_input_dir), Path(output_dir)
    stays = _scan(raw_input_dir, STAY_TABLE)
    others = {table: _scan(raw_input_dir, table) for table in OTHER_TABLES}  # also: every table is there
    billing = {table: _scan(raw_input_dir, table) for table in BILLING_TABLES} if with_billing else {}

    # The ids of every row, as each table spells them: small, and read once for all that follows.
    ids = pl.concat(
        count_ids(rows, column).with_columns(pl.lit(table).alias("table"))
        for table, rows, column in [
            (STAY_TABLE, stays, "MRN"),
            *((table, others[table], column) for table, column in OTHER_TABLES.items()),
        ]
    ).collect(engine="streaming")
    repairs, repaired = resolve_ids(ids)
    for kind in KINDS:
        logger.info(
            f"{kind}s a spreadsheet wrote in scientific notation (distinct spellings in the tables the "
            f"config reads; one that is not repaired stays as it is): {_shown(repaired[kind])}"
        )
    ids = ids.join(repairs, on=["LOG_ID", "MRN"], how="left", nulls_equal=True)
    billing_ids = None
    if billing:
        # The two tables have no LOG_ID. Their spellings are repaired against the ids of all tables, but
        # the repairs of the other tables stay those above, so that their events are the default spec's.
        billing_ids = pl.concat(
            count_ids(
                rows.with_columns(pl.lit(None, pl.String).alias("LOG_ID")), BILLING_TABLES[table]
            ).with_columns(pl.lit(table).alias("table"))
            for table, rows in billing.items()
        ).collect(engine="streaming")
        all_repairs, all_repaired = resolve_ids(pl.concat([ids.select(KINDS), billing_ids.select(KINDS)]))
        logger.info(
            "MRNs a spreadsheet wrote in scientific notation, with the tables of the opt-in spec "
            f"({', '.join(BILLING_TABLES)}): {_shown(all_repaired['MRN'])}"
        )
        billing_ids = billing_ids.join(all_repairs, on=["LOG_ID", "MRN"], how="left", nulls_equal=True)
    # patient_information with its ids repaired: the stays and surgeries the config emits.
    info = (
        stays.with_columns(_text("LOG_ID").alias("LOG_ID"), _text("MRN").alias("MRN"))
        .join(repairs.lazy(), on=["LOG_ID", "MRN"], how="left", nulls_equal=True)
        .with_columns(pl.col("repaired_LOG_ID").alias("LOG_ID"), pl.col("repaired_MRN").alias("MRN"))
        .drop("repaired_LOG_ID", "repaired_MRN")
    )

    counts = check_stays(info)
    broken = {k: v for k, v in counts.items() if k != "stays" and v}
    logger.info(f"Hospital stays of {STAY_TABLE}: {_shown(counts)}")
    if sum(broken.values()) > MAX_INCONSISTENT_STAYS * max(counts["stays"], 1):
        raise ValueError(
            f"{sum(broken.values())} of {counts['stays']} hospital stays break an assumption of the MOVER "
            f"config ({broken}); more than {MAX_INCONSISTENT_STAYS:.1%} is not the release this ETL was "
            "written for."
        )
    surgeries = check_surgeries(info)
    logger.info(f"Surgeries of {STAY_TABLE}: {_shown(surgeries)}")
    if surgeries["on_several_stays"]:
        raise ValueError(
            f"{surgeries['on_several_stays']} of {surgeries['surgeries']} surgeries have rows with more than "
            "one admission or discharge time. The MOVER config places the diagnoses and complications of a "
            "surgery at the smallest discharge time of its rows as text, which is then not the stay's "
            "discharge; this is not the release this ETL was written for."
        )
    for table, column in COMPARED_AS_RECORDED.items():
        padded = count_padded_values(stays if table == STAY_TABLE else others[table], column)
        if padded:
            raise ValueError(
                f"{padded} values of {table}.{column} have blanks around them. The MOVER config compares "
                "this column with fixed values as recorded and would miss them; this is not the release "
                "this ETL was written for."
            )

    output_dir.mkdir(parents=True, exist_ok=True)
    # Sorted, so that a rerun writes the same file (a join does not keep the order of its left side).
    spellings = pl.concat(
        [frame.lazy().select("MRN", "repaired_MRN") for frame in (ids, billing_ids) if frame is not None]
    )
    subjects = (
        build_subject_ids(info.select("MRN"), spellings)
        .join(build_first_admissions(info).rename({"MRN": "repaired_MRN"}), on="repaired_MRN", how="left")
        .join(build_record_ends(info).rename({"MRN": "repaired_MRN"}), on="repaired_MRN", how="left")
        .sort("subject_id", "MRN")
        .collect()
    )
    written = [_write(subjects, output_dir / "subjects.parquet")]
    without_end = subjects.filter(pl.col("record_end").is_null())["subject_id"].n_unique()
    logger.info(
        f"Wrote {subjects.height:,} subject rows ({subjects['subject_id'].n_unique():,} patients of "
        f"{STAY_TABLE}, under every spelling of their MRN; without a record end: "
        f"{_shown({'patients': without_end})['patients']})"
    )
    surgery_table = build_surgeries(
        ids.lazy().filter(pl.col("table").is_in(list(SURGERY_TABLES))), info
    ).collect()
    written.append(_write(surgery_table, output_dir / f"{SURGERY_TABLE}.parquet"))
    logger.info(f"Wrote {surgery_table.height:,} rows of {SURGERY_TABLE}")
    for table in OTHER_TABLES:
        outside = count_rows_outside_cohort(ids.lazy().filter(pl.col("table") == table), subjects)
        logger.info(
            f"Rows of {table} by patient (a row whose patient is not in {STAY_TABLE} is not converted; an "
            f"MRN in scientific notation is repaired first): {_shown(outside)}"
        )
    for table in BILLING_TABLES if billing_ids is not None else ():
        table_ids = billing_ids.lazy().filter(pl.col("table") == table)
        outside = count_rows_outside_cohort(table_ids, subjects)
        logger.info(
            f"Rows of {table} by patient (a row whose patient is not in {STAY_TABLE} is not converted; an "
            f"MRN in scientific notation is repaired first): {_shown(outside)}"
        )
        late = count_rows_without_record_end(table_ids, subjects)
        logger.info(
            f"Rows of {table} whose patient has no record end (no usable last discharge; not converted): "
            f"{_shown(late)}"
        )
    for table, columns in TIME_COLUMNS.items():
        late = count_after_release(stays if table == STAY_TABLE else others[table], columns)
        logger.info(
            f"Times of {table} after the release date ({RELEASE_END:%Y-%m-%d}; treated as missing, so the "
            f"event they would time is not emitted): {_shown(late)}"
        )
    name_tables = {**NAME_TABLES, **(BILLING_NAME_TABLES if with_billing else {})}
    for side_table, (raw_table, code, name) in name_tables.items():
        rows = _scan(raw_input_dir, raw_table)
        if side_table == "billing_code_names":
            names = build_billing_code_names(rows).collect()
        else:
            names = build_names(rows, code, name).collect()
        written.append(_write(names, output_dir / f"{side_table}.parquet"))
        logger.info(f"Wrote {names.height:,} rows of {side_table}")
    return written


@Stage.register(stage_name=STAGE_NAME, is_metadata=False, default_config={"with_billing": False})
def main(cfg) -> None:
    """Write the side tables of the release in ``input_dir`` for the spec to join."""
    if cfg.worker != 0:
        return
    write_side_tables(
        Path(cfg.input_dir), Path(cfg.stage_cfg.output_dir), with_billing=bool(cfg.stage_cfg.with_billing)
    )
