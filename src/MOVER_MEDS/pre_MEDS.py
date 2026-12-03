"""The ``mover_side_tables`` pre-stage: the small side tables the MESSY config joins.

The MESSY config (`event_configs.yaml`) reads the raw MOVER tables as they are and turns their rows
into events. Three things it needs cannot be computed row by row, and MESSY cannot reduce a table over
its own rows (self-joins are rejected, and its expression language has no aggregates), so this stage
computes them and the config joins the results back:

- `subjects`: one row per patient of `patient_information`, the table that defines MOVER's cohort
  (one row per surgery). MOVER identifies a patient by `MRN`, a string, and MEDS needs an integer
  `subject_id`: the patient's rank in the sorted list of that table's MRNs, so the ids do not depend
  on row order or on a hash function. The same row carries the two inputs of `MEDS_BIRTH`, which is a
  fact about the patient while MOVER records an age on every surgery row: the patient's first hospital
  admission and the age recorded on it. A row of another table whose MRN is not in
  `patient_information` gets no `subject_id` from the join and MEDS-Extract leaves it out: such a
  patient has no demographics and no hospital stay, and would otherwise be a subject without a single
  event whenever its rows carry no usable time. The stage logs how many rows and patients that is.
- `lab_names` and `medication_names`: one name per lab code and per medication id. MOVER writes the
  name on every row and some codes carry several spellings; a code gets its most frequent name, so
  that `metadata/codes.parquet` has one description per code.

It also checks the facts about the release that the config relies on, and stops the run when one does
not hold:

- The config emits the events of a hospital stay once per surgery row and lets MEDS-Extract merge the
  identical ones, so the rows of one stay must agree on its discharge and a patient's stays must not
  overlap. The stage logs how many stays break this and stops when that is more than
  `MAX_INCONSISTENT_STAYS` of the stays (`check_stays`).
- The two tables without a time find the stay of their surgery through `LOG_ID` and `MRN`, with a join
  that takes the smallest admission and discharge time as text. That is the surgery's stay only as
  long as every surgery names one stay (`check_surgeries`).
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


def build_subject_ids(mrns: pl.LazyFrame) -> pl.LazyFrame:
    """Number the patients: `subject_id` is the 1-based rank of the `MRN` in sorted order.

    Args:
        mrns: A frame with a text column `MRN`: the patient ids of `patient_information`, in any order,
            with repeats.

    Returns:
        A frame of `MRN` and `subject_id`, one row per distinct non-blank MRN, sorted.

    Examples:
        >>> build_subject_ids(pl.LazyFrame({"MRN": ["b", "a", "b", None, " ", "c"]})).collect()
        shape: (3, 2)
        ┌─────┬────────────┐
        │ MRN ┆ subject_id │
        │ --- ┆ ---        │
        │ str ┆ i64        │
        ╞═════╪════════════╡
        │ a   ┆ 1          │
        │ b   ┆ 2          │
        │ c   ┆ 3          │
        └─────┴────────────┘
    """
    return (
        mrns.select(_text("MRN").alias("MRN"))
        .drop_nulls()
        .unique()
        .sort("MRN")
        .with_row_index("subject_id", offset=1)
        .select("MRN", pl.col("subject_id").cast(pl.Int64))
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


def build_names(rows: pl.LazyFrame, code: str, name: str) -> pl.LazyFrame:
    """Choose one name per code: the most frequent one, the first in sorted order on a tie.

    Args:
        rows: The raw table (columns read as text).
        code: The code column.
        name: The name column.

    Returns:
        A frame of `code` (under its own name) and `description`, one row per code that has at least
        one non-blank name, sorted by code.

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
    return (
        rows.select(_text(code).alias(code), _text(name).alias("description"))
        .drop_nulls()
        .group_by(code, "description")
        .len()
        .sort([code, "len", "description"], descending=[False, True, False])
        .unique(code, keep="first", maintain_order=True)
        .select(code, "description")
    )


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


def count_rows_outside_cohort(mrns: pl.LazyFrame, subjects: pl.DataFrame) -> dict[str, int]:
    """Count the rows of a table whose patient is not a subject.

    Args:
        mrns: A frame with a text column `MRN`: the patient id of every row of one raw table.
        subjects: The `subjects` side table.

    Returns:
        `rows`: the number of rows; `rows_outside`: the rows whose MRN is blank or names no subject
        (they are not converted); `patients_outside`: the distinct MRNs on them.

    Examples:
        >>> subjects = build_subject_ids(pl.LazyFrame({"MRN": ["a", "b"]})).collect()
        >>> count_rows_outside_cohort(pl.LazyFrame({"MRN": ["a", "c", "c", "d", None, "b"]}), subjects)
        {'rows': 6, 'rows_outside': 4, 'patients_outside': 2}
    """
    outside = (
        mrns.select(_text("MRN").alias("MRN"))
        .join(subjects.lazy().select("MRN"), on="MRN", how="anti")
        .select(
            pl.len().alias("rows_outside"), pl.col("MRN").drop_nulls().n_unique().alias("patients_outside")
        )
        .collect()
        .row(0, named=True)
    )
    return {"rows": int(mrns.select(pl.len()).collect().item()), **outside}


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


def write_side_tables(raw_input_dir: Path, output_dir: Path) -> list[Path]:
    """Write the side tables of the release in `raw_input_dir` to `output_dir`.

    Args:
        raw_input_dir: The EMR folder of MOVER's EPIC release, as unpacked.
        output_dir: Where to write `subjects.parquet`, `lab_names.parquet` and
            `medication_names.parquet`; created if needed.

    Returns:
        The written files.

    Raises:
        FileNotFoundError: If a raw table the config reads is not present in `raw_input_dir`.
        ValueError: If the release breaks a fact the config relies on: more than
            `MAX_INCONSISTENT_STAYS` of the hospital stays are inconsistent (`check_stays`), a surgery
            names more than one stay (`check_surgeries`), or a column the config compares as recorded
            has blanks around its values (`count_padded_values`).
    """
    raw_input_dir, output_dir = Path(raw_input_dir), Path(output_dir)
    stays = _scan(raw_input_dir, STAY_TABLE)
    others = {table: _scan(raw_input_dir, table) for table in OTHER_TABLES}  # also: every table is there

    counts = check_stays(stays)
    broken = {k: v for k, v in counts.items() if k != "stays" and v}
    logger.info(f"Hospital stays of {STAY_TABLE}: {_shown(counts)}")
    if sum(broken.values()) > MAX_INCONSISTENT_STAYS * max(counts["stays"], 1):
        raise ValueError(
            f"{sum(broken.values())} of {counts['stays']} hospital stays break an assumption of the MOVER "
            f"config ({broken}); more than {MAX_INCONSISTENT_STAYS:.1%} is not the release this ETL was "
            "written for."
        )
    surgeries = check_surgeries(stays)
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
    subjects = (
        build_subject_ids(stays.select("MRN"))
        .join(build_first_admissions(stays), on="MRN", how="left")
        .sort("subject_id")
        .collect()
    )
    written = [_write(subjects, output_dir / "subjects.parquet")]
    logger.info(f"Wrote {subjects.height:,} subject rows (the patients of {STAY_TABLE})")
    for table, column in OTHER_TABLES.items():
        outside = count_rows_outside_cohort(others[table].select(pl.col(column).alias("MRN")), subjects)
        logger.info(
            f"Rows of {table} whose patient is not in {STAY_TABLE} (not converted): {_shown(outside)}"
        )
    for table, columns in TIME_COLUMNS.items():
        late = count_after_release(stays if table == STAY_TABLE else others[table], columns)
        logger.info(
            f"Times of {table} after the release date ({RELEASE_END:%Y-%m-%d}; treated as missing, so the "
            f"event they would time is not emitted): {_shown(late)}"
        )
    for side_table, (raw_table, code, name) in NAME_TABLES.items():
        names = build_names(_scan(raw_input_dir, raw_table), code, name).collect()
        written.append(_write(names, output_dir / f"{side_table}.parquet"))
        logger.info(f"Wrote {names.height:,} rows of {side_table}")
    return written


@Stage.register(stage_name=STAGE_NAME, is_metadata=False, default_config={})
def main(cfg) -> None:
    """Write the side tables of the release in ``input_dir`` for the spec to join."""
    if cfg.worker != 0:
        return
    write_side_tables(Path(cfg.input_dir), Path(cfg.stage_cfg.output_dir))
