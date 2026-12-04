"""The ``mover_sis_side_tables`` pre-stage of the `MOVER_SIS` spec: side tables, repaired ids and checks.

MOVER's SIS EMR (`sis_emr.tar.gz`, 2015 to 2017, recorded in another system than the EPIC part) is its own
MEDS dataset, `MOVER_SIS`, converted by `sis_event_configs.yaml`. Its subject is a surgery: the `PID` of
`patient_information`, which has one row per `PID`. The spec reads the raw tables as they are; what it
cannot compute row by row, this stage computes, and the spec joins it back:

- `subjects`: the integer `subject_id` of every `PID` *spelling*. `subject_id` is the 1-based rank of the
  surgery's id in sorted order, so it does not depend on row order or on a hash function. A spreadsheet
  rewrote 16 ids of `patient_information` (and of `patient_medication`) in scientific notation
  (`1.23E+15`), while other tables carry the intact id. The stage maps each rewritten id back to the one
  intact id that a spreadsheet spells that way (`repair_ids`, the rule of MOVER-MEDS issue #4), ranks the
  surgery by its intact id and gives every spelling the surgery's `subject_id`, so the tables' raw `PID`
  columns join unchanged. A row whose `PID` names no surgery of `patient_information` finds no
  `subject_id` and MEDS-Extract leaves it out; the stage logs how many.
- `drug_names`: one name per raw `Drug_name`, stripped and with runs of whitespace collapsed to one blank
  (the release writes `Propofol  drip` with two). dftly has no replace function, so this cannot be done
  in the spec.
- `procedures`: the free text `Procedure` of each surgery, cleaned the same way (it holds line breaks).
  The spec puts it in `text_value` only, never in a code.
- `io_types`: the direction of each intake and output `Type`, from the sign of its non-zero volumes. A
  volume is negative for an output and positive for an intake; a volume of 0 has no sign, and takes its
  type's direction.

It checks the facts about the release that the spec relies on, and stops the run when one does not hold:

- Every time value the spec reads is missing (`\\N`, blank) or parses in one of the layouts the spec gives
  its column (`TIME_COLUMNS`, `count_unparsed_times`). The spec parses non-strictly, because `\\N` marks a
  missing value; this check is what keeps a value in another layout from being dropped unnoticed.
- Every numeric column the spec reads holds numbers or `\\N` only (`NUMERIC_COLUMNS`,
  `count_non_numeric`), for the same reason.
- `patient_information` has one row per `PID`, and every surgery has a time it entered the operating room.

And it logs, with counts from 1 to 19 left out (`_shown`): the id repair, per table the rows outside the
cohort and the rows the repair kept, exact duplicate rows (MEDS-Extract merges identical events), the rows
outside the surgery's operating-room window, and whether `patient_ventilator` stops at the row limit of a
spreadsheet (it does in the tested release: `EXCEL_MAX_DATA_ROWS`).

It runs as a MEDS-Extract pre-stage, which the spec declares (`etl.pre_stages`). It reads the raw tables
from the run's ``input_dir`` and writes the side tables into its own output directory, which
``convert_to_parquet`` searches before ``input_dir``. The raw release is never modified.
"""

from __future__ import annotations

import logging
import math
import os
import re
from collections.abc import Iterable
from datetime import timedelta
from pathlib import Path

import polars as pl
from MEDS_transforms.stages import Stage

logger = logging.getLogger(__name__)

STAGE_NAME = "mover_sis_side_tables"

#: The table that defines the cohort: one row per surgery.
COHORT_TABLE = "patient_information"
#: The id column of every table.
ID = "PID"
#: The tables the spec reads besides `COHORT_TABLE` (file names without `.csv`).
OTHER_TABLES = (
    "patient_medication",
    "patient_labs",
    "patient_input_output",
    "patient_vitals",
    "patient_observations",
    "patient_ventilator",
    "patient_a_line",
    "patient_procedure_events",
)

#: The release's missing-value marker.
MISSING = "\\N"

#: The two time layouts of the release: two-digit years, or ISO dates with seconds.
MDY = "%m/%d/%y %H:%M"
ISO = "%Y-%m-%d %H:%M:%S"

#: Raw table -> {time column: the layouts the spec parses it in, in order}. `patient_observations`
#: writes the cardiac output rows in the other layout.
TIME_COLUMNS: dict[str, dict[str, tuple[str, ...]]] = {
    COHORT_TABLE: dict.fromkeys(("OR_start", "OR_end", "Surgery_start", "Surgery_end"), (MDY,)),
    "patient_medication": {"Start_time": (MDY,), "End_time": (MDY,)},
    "patient_labs": {"Obs_time": (ISO,)},
    "patient_input_output": {"IO_datetime": (ISO,)},
    "patient_vitals": {"Obs_time": (ISO,)},
    "patient_observations": {"Obs_time": (ISO, MDY)},
    "patient_ventilator": {"Obs_time": (MDY,)},
    "patient_a_line": {"PlacementTime": (ISO,)},
    "patient_procedure_events": {"Event_time": (ISO,)},
}

#: Raw table -> the columns the spec reads as numbers (`::?float64`).
NUMERIC_COLUMNS: dict[str, tuple[str, ...]] = {
    COHORT_TABLE: ("Age", "Ht", "Wt"),
    "patient_medication": ("Dose",),
    "patient_labs": ("Na", "K", "Ca", "Gluc", "Ph", "PCO2", "PO2", "BE", "HCO3", "HgB"),
    "patient_input_output": ("Volume",),
    "patient_vitals": ("HRe", "HRp", "nSBP", "nMAP", "nDBP", "SP02"),
    "patient_observations": (
        "SVV", "PAPs", "PAPm", "PAPd", "LAPm", "CO", "Cer_ox_r", "Cer_ox_l", "Temp", "Temp2", "TOF",
        "SBP_FEM", "MAP_FEM", "DBP_FEM", "ICPm", "SBP_ART", "MAP_ART", "DBP_ART", "CVPm",
    ),
    "patient_ventilator": (
        "Agent_Fi", "Agent_Et", "ETC02", "FIC02", "TV", "RR", "PEEP", "PIP", "FIN20", "ETN20", "FI02", "ET02",
    ),
}  # fmt: skip

#: The data rows of a full spreadsheet (1,048,576 rows, one of them the header). A table of exactly this
#: many rows was cut off by a spreadsheet: `patient_ventilator` in the tested release.
EXCEL_MAX_DATA_ROWS = 1_048_575

#: Rows this far outside the operating-room window are logged separately (a different day, mostly).
FAR_OUTSIDE = timedelta(hours=24)

#: An id as the release writes it where no spreadsheet touched it.
INTACT = re.compile(r"^[0-9a-f]{16}$")
#: An id a spreadsheet rewrote: one digit, optionally a point and decimals, `E+` and the exponent.
SCIENTIFIC = re.compile(r"^[0-9](?:\.([0-9]+))?E\+[0-9]+$")
#: An intact id a spreadsheet takes for a number.
NUMBER_LIKE = re.compile(r"^[0-9]+(?:e[0-9]+)?$")


def _text(column: str | pl.Expr) -> pl.Expr:
    """`column` as text stripped of surrounding whitespace; null where blank or the marker `\\N`."""
    stripped = (pl.col(column) if isinstance(column, str) else column).cast(pl.String).str.strip_chars()
    return pl.when((stripped.str.len_chars() > 0) & (stripped != MISSING)).then(stripped)


def clean_name(column: str | pl.Expr) -> pl.Expr:
    """`column` stripped, with every run of whitespace (line breaks included) as one blank; null if blank.

    Examples:
        >>> pl.DataFrame({"x": [" Propofol  drip ", "a\\r\\nb", "  ", "\\\\N", None]}).select(clean_name("x"))
        shape: (5, 1)
        ┌───────────────┐
        │ x             │
        │ ---           │
        │ str           │
        ╞═══════════════╡
        │ Propofol drip │
        │ a b           │
        │ null          │
        │ null          │
        │ null          │
        └───────────────┘
    """
    return _text(_text(column).str.replace_all(r"\s+", " "))


def _number(column: str) -> pl.Expr:
    return _text(column).cast(pl.Float64, strict=False)


def spreadsheet_spelling(value: str, decimals: int) -> str | None:
    """How a spreadsheet writes the id `value` in scientific notation with `decimals` decimals.

    Args:
        value: An id.
        decimals: The number of decimals of the spelling (2 for 3 significant digits, 5 for 6).

    Returns:
        The spelling, or None if `value` is no finite number.

    Examples:
        >>> spreadsheet_spelling("1234567890123456", 2), spreadsheet_spelling("1234567890123456", 5)
        ('1.23E+15', '1.23457E+15')
        >>> spreadsheet_spelling("123456789012e123", 2)
        '1.23E+134'
        >>> spreadsheet_spelling("1234e12345678901", 2) is None  # 1234 times 10 to a huge power: no number
        True
        >>> spreadsheet_spelling("12ab34cd56ef7890", 2) is None
        True
    """
    try:
        number = float(value)
    except ValueError:
        return None
    return f"{number:.{decimals}E}" if math.isfinite(number) else None


def _decimals(spelling: str) -> int | None:
    """The decimals of an id in scientific notation, or None if `spelling` is not one."""
    match = SCIENTIFIC.match(spelling)
    return None if match is None else len(match.group(1) or "")


def _matches(spellings: Iterable[str], ids: Iterable[str]) -> dict[str, set[str]]:
    """For each spelling in scientific notation, the ids among `ids` a spreadsheet writes that way."""
    wanted = {s: d for s in spellings if (d := _decimals(s)) is not None}
    numbers = [v for v in ids if INTACT.match(v) and NUMBER_LIKE.match(v)]
    found: dict[str, set[str]] = {s: set() for s in wanted}
    for decimals in set(wanted.values()):
        for v in numbers:
            spelling = spreadsheet_spelling(v, decimals)
            if spelling in found and wanted[spelling] == decimals:
                found[spelling].add(v)
    return found


def repair_ids(cohort: Iterable[str], others: Iterable[str]) -> tuple[dict[str, str], dict[str, int]]:
    """Map the ids a spreadsheet rewrote in scientific notation to the intact ids they stand for.

    Args:
        cohort: The ids of `patient_information`, as written (one per surgery).
        others: The ids of the other tables, as written, with repeats.

    Returns:
        The map from a spelling to the intact id of its surgery, for the spellings that are repaired; and
        counts: the cohort ids in scientific notation (`in_scientific_notation`), how many of them are
        repaired (`repaired`), match several intact ids (`ambiguous`) or none (`without_a_match`); and the
        other spellings in scientific notation that are no cohort id (`other_spellings`), and how many of
        them are linked to a surgery (`other_spellings_linked`).

    A cohort id in scientific notation is repaired to the intact id of the other tables that is no cohort
    id itself (that one is another surgery), looks like a number and is a finite number whose spreadsheet
    spelling, `f"{float(v):.{k}E}"` with the spelling's `k` decimals, is the cohort id. It is repaired only
    when exactly one intact id does, and no other cohort spelling claims that id; otherwise it stays as it
    is, a surgery whose rows in the other tables cannot be told apart. A spelling in scientific notation in
    the other tables that is no cohort id (a spreadsheet wrote some ids with 6 significant digits there) is
    linked to the cohort surgery whose intact id it spells, when exactly one does.

    Examples:
        >>> a, b, c = "1234567890123456", "1234999999999999", "9876543210987654"
        >>> cohort = ["1.23E+15", "9.88E+15", "5.55E+15", "0123456789abcdef"]
        >>> others = [a, b, c, c, "9.87654E+15", "1.23457E+15", "0123456789abcdef"]
        >>> repaired, counts = repair_ids(cohort, others)
        >>> repaired == {"9.88E+15": c, "9.87654E+15": c}
        True
        >>> counts  # doctest: +NORMALIZE_WHITESPACE
        {'in_scientific_notation': 3, 'repaired': 1, 'ambiguous': 1, 'without_a_match': 1,
         'other_spellings': 2, 'other_spellings_linked': 1}

        `1.23E+15` matches `a` and `b` and stays as it is, as does `1.23457E+15` (whose intact id is no
        surgery's); `5.55E+15` matches nothing.
    """
    cohort = list(dict.fromkeys(cohort))
    cohort_set = set(cohort)
    others = set(others) - cohort_set
    candidates = _matches(cohort, sorted(others))
    claims: dict[str, int] = {}
    for found in candidates.values():
        for v in found:
            claims[v] = claims.get(v, 0) + 1
    repaired = {
        s: next(iter(found))
        for s, found in candidates.items()
        if len(found) == 1 and claims[next(iter(found))] == 1
    }
    # The surgeries' intact ids: the cohort ids that are intact, and the repaired ones.
    intact_ids = {repaired.get(p, p) for p in cohort}
    other_spellings = _matches(sorted(others), sorted(intact_ids))
    linked = {s: next(iter(found)) for s, found in other_spellings.items() if len(found) == 1}
    counts = {
        "in_scientific_notation": len(candidates),
        "repaired": len(repaired),
        "ambiguous": sum(
            len(found) > 1 or (len(found) == 1 and s not in repaired) for s, found in candidates.items()
        ),
        "without_a_match": sum(not found for found in candidates.values()),
        "other_spellings": len(other_spellings),
        "other_spellings_linked": len(linked),
    }
    return {**repaired, **linked}, counts


def build_subjects(cohort: Iterable[str], repaired: dict[str, str]) -> pl.DataFrame:
    """Number the surgeries and give every spelling of a surgery's id its `subject_id`.

    Args:
        cohort: The ids of `patient_information`, as written.
        repaired: The map from a spelling to an intact id (`repair_ids`).

    Returns:
        A frame of `PID` (a spelling) and `subject_id`, sorted by `subject_id` and `PID`. `subject_id` is
        the 1-based rank of the surgery's intact id (its id as written where it is not repaired).

    Examples:
        >>> intact = "1234567890123456"
        >>> build_subjects(["c", "1.23E+15", "a"], {"1.23E+15": intact, "1.23457E+15": intact})
        shape: (5, 2)
        ┌──────────────────┬────────────┐
        │ PID              ┆ subject_id │
        │ ---              ┆ ---        │
        │ str              ┆ i64        │
        ╞══════════════════╪════════════╡
        │ 1.23457E+15      ┆ 1          │
        │ 1.23E+15         ┆ 1          │
        │ 1234567890123456 ┆ 1          │
        │ a                ┆ 2          │
        │ c                ┆ 3          │
        └──────────────────┴────────────┘
    """
    cohort = list(dict.fromkeys(cohort))
    intact = sorted({repaired.get(p, p) for p in cohort})
    rank = {v: i for i, v in enumerate(intact, start=1)}
    rows = {(p, rank[repaired.get(p, p)]) for p in cohort}
    rows |= {(v, rank[v]) for v in intact}
    rows |= {(s, rank[v]) for s, v in repaired.items() if v in rank}
    return pl.DataFrame(sorted(rows, key=lambda r: (r[1], r[0])), schema=[ID, "subject_id"], orient="row")


def build_drug_names(rows: pl.LazyFrame) -> pl.LazyFrame:
    """One cleaned name per raw `Drug_name` (`clean_name`).

    Examples:
        >>> rows = pl.LazyFrame({"Drug_name": ["Propofol  drip", "Propofol", "Propofol", " "]})
        >>> build_drug_names(rows).collect()
        shape: (2, 2)
        ┌────────────────┬───────────────┐
        │ Drug_name      ┆ drug          │
        │ ---            ┆ ---           │
        │ str            ┆ str           │
        ╞════════════════╪═══════════════╡
        │ Propofol       ┆ Propofol      │
        │ Propofol  drip ┆ Propofol drip │
        └────────────────┴───────────────┘
    """
    return (
        rows.select("Drug_name", clean_name("Drug_name").alias("drug"))
        .drop_nulls()
        .unique()
        .sort("Drug_name")
    )


def build_io_types(rows: pl.LazyFrame) -> pl.LazyFrame:
    """The direction of each intake and output `Type`: the sign its non-zero volumes share.

    Returns:
        A frame of `Type` (as written) and `io_direction`: `INPUT` if its non-zero volumes are all positive,
        `OUTPUT` if they are all negative, null if they have both signs or there are none.

    Examples:
        >>> rows = pl.LazyFrame({
        ...     "Type": ["Urine", "Urine", "Plasmalyte", "Odd", "Odd", "Zero", "Zero"],
        ...     "Volume": ["-100", "0", "400", "5", "-5", "0", "\\\\N"],
        ... })
        >>> build_io_types(rows).collect().rows()
        [('Odd', None), ('Plasmalyte', 'INPUT'), ('Urine', 'OUTPUT'), ('Zero', None)]
    """
    volume = _number("Volume")
    return (
        rows.group_by("Type")
        .agg((volume > 0).sum().alias("pos"), (volume < 0).sum().alias("neg"))
        .select(
            "Type",
            pl.when((pl.col("pos") > 0) & (pl.col("neg") == 0))
            .then(pl.lit("INPUT"))
            .when((pl.col("neg") > 0) & (pl.col("pos") == 0))
            .then(pl.lit("OUTPUT"))
            .alias("io_direction"),
        )
        .drop_nulls("Type")
        .sort("Type")
    )


def count_unparsed_times(rows: pl.LazyFrame, columns: dict[str, tuple[str, ...]]) -> dict[str, int]:
    """Count, per time column, the values that are not missing and parse in none of its layouts.

    Examples:
        >>> values = ["2016-01-02 09:30:00", "1/2/16 9:31", "\\\\N", None, "2016-01-02T09:30"]
        >>> rows = pl.LazyFrame({"t": values})
        >>> count_unparsed_times(rows, {"t": ("%Y-%m-%d %H:%M:%S", "%m/%d/%y %H:%M")})
        {'t': 1}
        >>> count_unparsed_times(rows, {"t": ("%Y-%m-%d %H:%M:%S",)})
        {'t': 2}
    """
    exprs = []
    for column, layouts in columns.items():
        value = _text(column)
        parsed = pl.coalesce([value.str.to_datetime(f, time_unit="us", strict=False) for f in layouts])
        exprs.append((value.is_not_null() & parsed.is_null()).sum().alias(column))
    counts = rows.select(exprs).collect()
    return {c: int(counts[c].item()) for c in columns}


def count_non_numeric(rows: pl.LazyFrame, columns: Iterable[str]) -> dict[str, int]:
    """Count, per column, the values that are not missing and are no number.

    Examples:
        >>> count_non_numeric(pl.LazyFrame({"x": ["1", "-2.5", "\\\\N", "", None, "n/a"]}), ["x"])
        {'x': 1}
    """
    columns = list(columns)
    counts = rows.select(
        (_text(c).is_not_null() & _number(c).is_null()).sum().alias(c) for c in columns
    ).collect()
    return {c: int(counts[c].item()) for c in columns}


def parse_times(column: str, layouts: tuple[str, ...]) -> pl.Expr:
    """`column` parsed in the first of `layouts` it fits, null where missing."""
    value = _text(column)
    return pl.coalesce([value.str.to_datetime(f, time_unit="us", strict=False) for f in layouts])


def count_outside_window(times: pl.LazyFrame, windows: pl.LazyFrame) -> dict[str, int]:
    """Count the timed rows of a table outside their surgery's operating-room window.

    Args:
        times: A frame of `subject_id` and `time`, one row per raw row (null where no time or no subject).
        windows: A frame of `subject_id`, `or_start` and `or_end`.

    Returns:
        `timed_rows`: the rows with a subject and a time; `before_or_start` and `after_or_end`: of them, the
        rows before the patient entered or after it left the operating room; `more_than_24h_outside`: the
        rows more than 24 hours outside it.

    Examples:
        >>> from datetime import datetime as dt
        >>> windows = pl.LazyFrame(
        ...     {"subject_id": [1], "or_start": [dt(2016, 1, 2, 9)], "or_end": [dt(2016, 1, 2, 12)]}
        ... )
        >>> times = pl.LazyFrame({"subject_id": [1, 1, 1, 1, None], "time": [
        ...     dt(2016, 1, 2, 10), dt(2016, 1, 2, 8), dt(2016, 1, 9, 8), None, dt(2016, 1, 2, 10)]})
        >>> count_outside_window(times, windows)
        {'timed_rows': 3, 'before_or_start': 1, 'after_or_end': 1, 'more_than_24h_outside': 1}

        The row at 08:00 is before the start; the one a week later is after the end, and far outside.
    """
    joined = times.drop_nulls().join(windows, on="subject_id", how="inner")
    before = pl.col("time") < pl.col("or_start")
    after = pl.col("time") > pl.col("or_end")
    far = (pl.col("time") < pl.col("or_start") - FAR_OUTSIDE) | (
        pl.col("time") > pl.col("or_end") + FAR_OUTSIDE
    )
    counts = joined.select(
        pl.len().alias("timed_rows"),
        before.sum().alias("before_or_start"),
        after.sum().alias("after_or_end"),
        far.sum().alias("more_than_24h_outside"),
    ).collect()
    return {k: int(v) for k, v in counts.row(0, named=True).items()}


def _shown(counts: dict[str, int]) -> dict[str, int | str]:
    """`counts` for a log line: counts from 1 to 19 are not given as numbers (a log may be shared)."""
    return {k: (v if v == 0 or v >= 20 else "fewer than 20") for k, v in counts.items()}


def _scan(raw_input_dir: Path, table: str) -> pl.LazyFrame:
    """The raw table `table` of the release in `raw_input_dir`, every column as text."""
    candidates = [raw_input_dir / f"{table}{suffix}" for suffix in (".csv", ".csv.gz")]
    found = [fp for fp in candidates if fp.exists()]
    if not found:
        raise FileNotFoundError(
            f"No {table}.csv under {raw_input_dir}. Expected the EMR folder of MOVER's SIS release "
            "(sis_emr.tar.gz, unpacked): point input_dir at it."
        )
    return pl.scan_csv(found[0], infer_schema=False)


def _write(table: pl.DataFrame, out: Path) -> Path:
    """Write `table` to `out` atomically, so a rerun gives the same file."""
    tmp = out.with_name(f".{out.name}.tmp")
    table.write_parquet(tmp)
    os.replace(tmp, out)
    return out


def _check(problems: dict[str, int], what: str) -> None:
    bad = {k: v for k, v in problems.items() if v}
    if bad:
        raise ValueError(
            f"{what}: {_shown(bad)}. The MOVER_SIS spec would read such values as missing and drop them "
            "unnoticed; this is not the release this ETL was written for."
        )


def write_side_tables(raw_input_dir: Path, output_dir: Path) -> list[Path]:
    """Check the release in `raw_input_dir` and write its side tables to `output_dir`.

    Args:
        raw_input_dir: The EMR folder of MOVER's SIS release, as unpacked.
        output_dir: Where to write `subjects.parquet`, `drug_names.parquet`, `procedures.parquet` and
            `io_types.parquet`; created if needed.

    Returns:
        The written files.

    Raises:
        FileNotFoundError: If a raw table the spec reads is not present in `raw_input_dir`.
        ValueError: If the release breaks a fact the spec relies on: a time in another layout
            (`count_unparsed_times`), a value that is no number in a numeric column (`count_non_numeric`),
            a `PID` on two rows of `patient_information`, or a surgery without `OR_start`. The messages give
            counts only.
    """
    raw_input_dir, output_dir = Path(raw_input_dir), Path(output_dir)
    tables = {t: _scan(raw_input_dir, t) for t in (COHORT_TABLE, *OTHER_TABLES)}  # also: every table is there

    for table, columns in TIME_COLUMNS.items():
        _check(count_unparsed_times(tables[table], columns), f"Times of {table} in another layout")
    for table, columns in NUMERIC_COLUMNS.items():
        _check(count_non_numeric(tables[table], columns), f"Values of {table} that are no number")

    info = tables[COHORT_TABLE].select(_text(ID).alias(ID), "OR_start", "OR_end", "Procedure").collect()
    _check(
        {
            "rows without a PID": info[ID].null_count(),
            "PIDs on more than one row": info.height - info[ID].n_unique(),
            "rows without OR_start": info.select(_text("OR_start").is_null().sum()).item(),
        },
        f"Surgeries of {COHORT_TABLE}",
    )
    cohort = info[ID].to_list()
    other_ids = pl.concat(
        [tables[t].select(_text(ID).alias(ID)).unique() for t in OTHER_TABLES], how="vertical"
    ).collect()[ID]
    repaired, repair_counts = repair_ids(cohort, other_ids.drop_nulls().unique().to_list())
    logger.info(f"Ids of {COHORT_TABLE} a spreadsheet wrote in scientific notation: {_shown(repair_counts)}")

    output_dir.mkdir(parents=True, exist_ok=True)
    subjects = build_subjects(cohort, repaired)
    written = [_write(subjects, output_dir / "subjects.parquet")]
    logger.info(f"Wrote {subjects.height:,} subject rows ({len(cohort):,} surgeries of {COHORT_TABLE})")

    windows = (
        info.lazy()
        .join(subjects.lazy(), on=ID)
        .select(
            "subject_id",
            parse_times("OR_start", (MDY,)).alias("or_start"),
            parse_times("OR_end", (MDY,)).alias("or_end"),
        )
    )
    cohort_spellings = pl.LazyFrame({ID: cohort})
    for table in OTHER_TABLES:
        rows = tables[table]
        ids = rows.select(_text(ID).alias(ID))
        n_rows = ids.select(pl.len()).collect().item()
        kept = ids.join(subjects.lazy(), on=ID, how="inner")
        n_repaired = kept.join(cohort_spellings, on=ID, how="anti").select(pl.len()).collect().item()
        outside = (
            ids.join(subjects.lazy(), on=ID, how="anti")
            .select(pl.len().alias("rows"), pl.col(ID).drop_nulls().n_unique().alias("ids"))
            .collect()
        )
        duplicates = n_rows - rows.unique().select(pl.len()).collect().item()
        logger.info(
            f"Rows of {table}: {n_rows:,}; "
            + str(
                _shown(
                    {
                        "outside_the_cohort (not converted)": outside["rows"].item(),
                        "ids_outside_the_cohort": outside["ids"].item(),
                        "kept_by_repairing_their_id": n_repaired,
                        "exact_duplicates (merged into one event)": duplicates,
                    }
                )
            )
        )
        for column, layouts in TIME_COLUMNS[table].items():
            times = rows.select(_text(ID).alias(ID), parse_times(column, layouts).alias("time")).join(
                subjects.lazy(), on=ID, how="inner"
            )
            window = count_outside_window(times.select("subject_id", "time"), windows)
            logger.info(f"Times of {table}.{column} against the operating-room window: {_shown(window)}")
        if n_rows == EXCEL_MAX_DATA_ROWS:
            covered = kept.select(pl.col("subject_id").n_unique()).collect().item()
            logger.warning(
                f"{table} has exactly {EXCEL_MAX_DATA_ROWS:,} rows, the row limit of a spreadsheet: the "
                f"table is truncated, and holds the rows of {covered:,} of {len(cohort):,} surgeries."
            )

    drugs = build_drug_names(tables["patient_medication"]).collect()
    written.append(_write(drugs, output_dir / "drug_names.parquet"))
    cleaned = drugs.filter(pl.col("Drug_name") != pl.col("drug")).height
    logger.info(f"Wrote {drugs.height:,} rows of drug_names ({cleaned} names cleaned of extra whitespace)")
    procedures = (
        info.lazy().select(ID, clean_name("Procedure").alias("procedure")).drop_nulls().sort(ID).collect()
    )
    written.append(_write(procedures, output_dir / "procedures.parquet"))
    logger.info(f"Wrote {procedures.height:,} rows of procedures")
    io_types = build_io_types(tables["patient_input_output"]).collect()
    written.append(_write(io_types, output_dir / "io_types.parquet"))
    undirected = io_types["io_direction"].null_count()
    logger.info(f"Wrote {io_types.height:,} rows of io_types ({undirected} without one direction)")
    return written


@Stage.register(stage_name=STAGE_NAME, is_metadata=False, default_config={})
def main(cfg) -> None:
    """Check the release in ``input_dir`` and write the side tables for the spec to join."""
    if cfg.worker != 0:
        return
    write_side_tables(Path(cfg.input_dir), Path(cfg.stage_cfg.output_dir))
