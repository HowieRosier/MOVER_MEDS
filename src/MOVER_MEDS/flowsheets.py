"""The ``mover_flowsheets`` pre-stage: MOVER's EPIC flowsheet measurements as one compact input table.

MOVER ships the flowsheet rows of its EPIC patients (vital signs, anaesthesia-machine data, intake and
output, pain scores, devices...) as ``Epic_flowsheets_cleaned.tar.gz``: 19 CSV files
``flowsheets_cleaned/flowsheet_part<N>.csv``, 10.7 GB compressed and 152 GB unpacked, 1.44 billion rows
with the header ``<index>,LOG_ID,MRN,FLO_NAME,FLO_DISPLAY_NAME,RECORD_TYPE,RECORDED_TIME,MEAS_VALUE,UNITS``.
That is too large for MEDS-Extract to read as it is, and most of it is repetition: every row of a
hospital stay is repeated under each surgery (`LOG_ID`) of the stay, and many rows are exact copies, so
only about 12% of the rows are distinct per patient, item, time and value. This stage streams the
archive once, without unpacking it, and writes what the spec converts: one row per distinct measurement,
as parquet shards under ``flowsheets/`` in its output directory, which ``convert_to_parquet`` reads
before the run's ``input_dir``.

What it does, in order (README, "Flowsheet measurements"):

1. **Reads** every CSV of the archive (or of a folder that holds them unpacked) with every column as
   text, strips the blanks around names and values (about a third of ``FLO_NAME`` values are padded),
   and parses ``RECORDED_TIME`` (``%Y-%m-%d %H:%M:%S``). Rows without a patient, item, time or value are
   dropped and counted.
2. **Leaves out items** (an item is ``FLO_NAME``, ``FLO_DISPLAY_NAME`` and ``UNITS``):
   - the outcome items of the ``Complication/Disposition`` template (``OR COMPLICATIONS``,
     ``Disposition``), which record what happened after the surgery (`is_outcome_item`);
   - free-text items: ``Observations``, comments and attestation comments (`is_free_text_item`);
   - by default, the ``Custom Formula Data`` Min/Max Systolic/Diastolic items, summaries that EPIC
     computes from the blood pressures that are themselves converted (`is_formula_summary`);
   - items recorded for fewer than ``min_surgeries`` surgeries (distinct ``LOG_ID``).
3. **Splits** a blood pressure written ``systolic/diastolic`` (``120/80``) into two values with the
   component ``SYSTOLIC`` and ``DIASTOLIC``, for the blood-pressure items only (`is_blood_pressure_item`);
   a negative part is a placeholder and is dropped.
4. **Deduplicates** per patient, item, component, time and value. Repeats span the files of the archive,
   so the rows are first hash-partitioned by patient into ``n_buckets`` buckets on disk and each bucket
   is deduplicated on its own: memory is bounded by one bucket, not by the archive.
5. **Classifies the values**: a number is a ``NUMERIC_VALUE``. A text value recorded for at least
   ``min_value_patients`` patients is a category and becomes part of the code (``VALUE_CODE``), unless it
   is a date or a time of day. A rarer text, or a date or time, is kept as ``TEXT_VALUE`` when it starts
   like a number (``20 G``, ``<5``, ``3/14/21``, ``08:30``); any other rare text is free text and is
   dropped.
6. **Writes** the shards and logs aggregate counts only, and ``flowsheets_summary.json`` with the same
   counts and, per item, how many rows, surgeries and events it has and why it was left out.

Each output row has the columns the spec reads (`OUTPUT_SCHEMA`): the patient (``MRN``), the item
(``FLO_NAME``, ``FLO_DISPLAY_NAME``, ``UNITS`` as recorded, stripped), ``COMPONENT``, ``VALUE_CODE``, the
time, the numeric and the text value, and ``UNIT``, the unit of the code's values: the recorded one, or
for an item that EPIC stores without one, the unit it is known to be in (`implied_unit`; temperature in
°F, weight in ounces, height in inches), so that suMEDS can normalise it.

It runs as a MEDS-Extract pre-stage of the default spec, `MOVER`, and from the command line to build the
shards once for several runs (``python -m MOVER_MEDS.flowsheets --help``).
"""

from __future__ import annotations

import argparse
import hashlib
import json
import logging
import os
import re
import shutil
import tarfile
import time
from collections.abc import Iterator
from dataclasses import asdict, dataclass, field
from pathlib import Path
from typing import IO, Any

import polars as pl
import pyarrow as pa
import pyarrow.csv as pacsv
import pyarrow.parquet as pq

logger = logging.getLogger(__name__)

STAGE_NAME = "mover_flowsheets"

#: The archive as MOVER's download server names it, and the folder of CSVs inside it.
ARCHIVE_NAME = "Epic_flowsheets_cleaned.tar.gz"
FOLDER_NAME = "flowsheets_cleaned"
#: The file names of the CSVs in that folder.
MEMBER_RE = re.compile(r"^flowsheet_part\d+\.csv$")

#: The input prefix the spec reads: shards ``flowsheets/part-<n>.parquet`` in the stage's output dir.
TABLE = "flowsheets"
#: Written next to the shards once they are complete; holds the fingerprint of the input and options.
DONE_MARKER = ".flowsheets_done.json"
SUMMARY_FILE = "flowsheets_summary.json"
#: Bumped whenever the output for the same input and options changes, so a cache is not reused.
FORMAT_VERSION = 1

#: The columns of the raw CSVs that are read (the index column and RECORD_TYPE are not).
REQUIRED_COLUMNS = ("LOG_ID", "MRN", "FLO_NAME", "FLO_DISPLAY_NAME", "RECORDED_TIME", "MEAS_VALUE", "UNITS")
TIME_FORMAT = "%Y-%m-%d %H:%M:%S"

#: The columns of the output shards, in order: what the spec reads, nothing else.
OUTPUT_SCHEMA = pa.schema(
    [
        ("MRN", pa.string()),
        ("FLO_NAME", pa.string()),
        ("FLO_DISPLAY_NAME", pa.string()),
        ("UNITS", pa.string()),
        ("COMPONENT", pa.string()),
        ("VALUE_CODE", pa.string()),
        ("RECORDED_TIME", pa.timestamp("us")),
        ("NUMERIC_VALUE", pa.float64()),
        ("TEXT_VALUE", pa.string()),
        ("UNIT", pa.string()),
    ]
)

#: The rows of the on-disk buckets: the patient, the item's id, the component (0 none, 1 systolic,
#: 2 diastolic), the time and the value, a number or a text.
BUCKET_SCHEMA = pa.schema(
    [
        ("mrn", pa.string()),
        ("item", pa.uint32()),
        ("comp", pa.uint8()),
        ("time", pa.timestamp("us")),
        ("num", pa.float64()),
        ("text", pa.string()),
    ]
)
COMPONENTS = {1: "SYSTOLIC", 2: "DIASTOLIC"}

NUMBER_RE = r"^[-+]?(?:\d+\.?\d*|\.\d+)(?:[eE][-+]?\d+)?$"
BLOOD_PRESSURE_VALUE_RE = r"^(-?\d+(?:\.\d+)?)\s*/\s*(-?\d+(?:\.\d+)?)$"
#: A text that starts like a number, a comparison or a date: kept as text_value when it is rare.
STRUCTURED_TEXT_RE = r"^(?:[<>]=?|=)?\s*[-+]?\.?\d"
#: A date or a time of day: never a category (each patient's dates are shifted differently).
DATE_OR_TIME_RE = r"^\d{1,4}[/-]\d{1,2}(?:[/-]\d{1,4})?(?:\s|$)|^\d{1,2}:\d{2}"

#: The template that records the surgery's complications and disposition, which are outcomes.
OUTCOME_TEMPLATE = "Complication/Disposition"
OUTCOME_ITEMS = frozenset({"OR COMPLICATIONS", "Disposition"})
FREE_TEXT_DISPLAY_RE = re.compile(r"(?i)^(observations?|comments?|attestation comments?)$")
FREE_TEXT_TEMPLATE_RE = re.compile(r"(?i)\bcomments\b")
FORMULA_TEMPLATE = "Custom Formula Data"
FORMULA_SUMMARY_RE = re.compile(r"(?i)^(min|max) (systolic|diastolic)$")
BLOOD_PRESSURE_RE = re.compile(r"(?i)(?:^|[^a-z])n?i?bp(?:[^a-z]|$)")
#: The units EPIC stores some items in without recording them (README, "Flowsheet measurements").
IMPLIED_UNITS = {
    "Temp": "°F",
    "Weight": "oz",
    "Height": "in",
    "Pulse": "beats/min",
    "Heart Rate": "beats/min",
    "Resp": "breaths/min",
}
BLOOD_PRESSURE_UNIT = "mmHg"
#: A display name that ends in its unit in parentheses, e.g. "MAP (mmHg)".
UNIT_IN_NAME_RE = re.compile(r"\(([^()]+)\)\s*$")


@dataclass(frozen=True)
class Options:
    """The options of the stage (and of its command line), with their defaults."""

    #: Keep an item only if it is recorded for at least this many surgeries (distinct LOG_ID).
    min_surgeries: int = 100
    #: A text value is a category (part of the code) if recorded for at least this many patients.
    min_value_patients: int = 20
    #: Keep the "Custom Formula Data" Min/Max Systolic/Diastolic summaries.
    keep_formula_summaries: bool = False
    #: The number of on-disk buckets the rows are partitioned into by patient; memory scales with
    #: the size of one bucket (about 1/n_buckets of the archive's rows).
    n_buckets: int = 64
    #: The CSV block read at a time.
    block_size: int = 128 << 20
    #: The rows a bucket buffers in memory before they are written.
    flush_rows: int = 250_000

    def fingerprint_part(self) -> dict[str, Any]:
        """The options that change the output (the others only change speed and memory)."""
        return {
            "min_surgeries": self.min_surgeries,
            "min_value_patients": self.min_value_patients,
            "keep_formula_summaries": self.keep_formula_summaries,
        }


# ------------------------------------------------------------------------------------------------
# Items
# ------------------------------------------------------------------------------------------------


def is_outcome_item(flo_name: str, display: str) -> bool:
    """Whether the item records an outcome of the surgery (its complications or disposition).

    Examples:
        >>> is_outcome_item("Complication/Disposition", "OR COMPLICATIONS")
        True
        >>> is_outcome_item("Other", "Disposition"), is_outcome_item("Vital Signs", "Pulse")
        (True, False)
    """
    return flo_name == OUTCOME_TEMPLATE or display in OUTCOME_ITEMS


def is_free_text_item(flo_name: str, display: str) -> bool:
    """Whether the item is free text: observations and comments.

    Examples:
        >>> is_free_text_item("Vital Signs", "Observations")
        True
        >>> is_free_text_item("Anesthesia Attestation Comments", "Attestation comments")
        True
        >>> is_free_text_item("OR Intake and Output", "Other Output (Comment)")
        False
    """
    return bool(FREE_TEXT_DISPLAY_RE.match(display) or FREE_TEXT_TEMPLATE_RE.search(flo_name))


def is_formula_summary(flo_name: str, display: str) -> bool:
    """Whether the item is one of EPIC's computed blood-pressure summaries.

    Examples:
        >>> is_formula_summary("Custom Formula Data", "Max Systolic")
        True
        >>> is_formula_summary("Custom Formula Data", "BMI kg/m2"), is_formula_summary("Vital Signs", "BP")
        (False, False)
    """
    return flo_name == FORMULA_TEMPLATE and bool(FORMULA_SUMMARY_RE.match(display))


def is_blood_pressure_item(display: str) -> bool:
    """Whether the item is a blood pressure, whose ``n/n`` values are split.

    Examples:
        >>> [is_blood_pressure_item(d) for d in ["BP", "Arterial Line BP (ART)", "BP-ART A-line", "NIBP"]]
        [True, True, True, True]
        >>> [is_blood_pressure_item(d) for d in ["TOF (x / 4)", "MAP (mmHg)", "BPM"]]
        [False, False, False]
    """
    return bool(BLOOD_PRESSURE_RE.search(display))


def implied_unit(display: str, units: str | None) -> str | None:
    """The unit of an item's values: the recorded one, else the one EPIC stores the item in.

    Examples:
        >>> implied_unit("SpO2", "%"), implied_unit("Temp", None), implied_unit("Weight", None)
        ('%', '°F', 'oz')
        >>> implied_unit("MAP (mmHg)", None), implied_unit("TOF (x / 4)", None), implied_unit("EKG", None)
        ('mmHg', None, None)
    """
    if units:
        return units
    if display in IMPLIED_UNITS:
        return IMPLIED_UNITS[display]
    if match := UNIT_IN_NAME_RE.search(display):
        from sumeds.units import to_ucum

        if to_ucum(match.group(1).strip()) is not None:
            return match.group(1).strip()
    return None


@dataclass
class ItemRegistry:
    """Integer ids for the items met while streaming, and why an item is left out."""

    keep_formula_summaries: bool = False
    ids: dict[tuple[str, str, str | None], int] = field(default_factory=dict)
    excluded: dict[int, str] = field(default_factory=dict)

    def exclusion(self, flo_name: str, display: str) -> str | None:
        if is_outcome_item(flo_name, display):
            return "outcome"
        if is_free_text_item(flo_name, display):
            return "free_text"
        if not self.keep_formula_summaries and is_formula_summary(flo_name, display):
            return "formula_summary"
        return None

    def ids_for(self, items: pl.DataFrame) -> pl.DataFrame:
        """``items`` (distinct ``flo_name``, ``display``, ``units``) with their id as ``item``."""
        out = []
        for flo_name, display, units in items.iter_rows():
            key = (flo_name, display, units)
            if key not in self.ids:
                self.ids[key] = len(self.ids)
                if reason := self.exclusion(flo_name, display):
                    self.excluded[self.ids[key]] = reason
            out.append(self.ids[key])
        return items.with_columns(pl.Series("item", out, dtype=pl.UInt32))

    def frame(self) -> pl.DataFrame:
        """One row per item: its id, names, units, whether it is a blood pressure, its unit."""
        rows = [
            (
                i,
                flo_name,
                display,
                units,
                is_blood_pressure_item(display),
                implied_unit(display, units),
                self.excluded.get(i),
            )
            for (flo_name, display, units), i in self.ids.items()
        ]
        return pl.DataFrame(
            rows,
            schema={
                "item": pl.UInt32,
                "FLO_NAME": pl.String,
                "FLO_DISPLAY_NAME": pl.String,
                "UNITS": pl.String,
                "blood_pressure": pl.Boolean,
                "UNIT": pl.String,
                "excluded": pl.String,
            },
            orient="row",
        )


# ------------------------------------------------------------------------------------------------
# Reading
# ------------------------------------------------------------------------------------------------


class FlowsheetReadError(RuntimeError):
    """A failure to read the archive.

    Its message names files, columns and counts, never values.
    """


def find_source(path: str | Path | None, search_dirs: list[Path]) -> Path:
    """Locate the flowsheets: the archive, or a folder of the unpacked CSVs.

    Args:
        path: The archive, or a folder that holds it, its unpacked ``flowsheets_cleaned`` folder or the
            CSVs themselves. If not given, each of ``search_dirs`` is tried in that way.
        search_dirs: Where to look when ``path`` is not given.

    Returns:
        The archive's path, or the folder that holds the ``flowsheet_part<N>.csv`` files. An unpacked
        folder is preferred to the archive in the same place: it is faster to read.

    Raises:
        FileNotFoundError: If nothing is found.
    """
    candidates = [Path(path)] if path else [Path(d) for d in search_dirs]
    for base in candidates:
        if base.is_file():
            return base
        for folder in (base, base / FOLDER_NAME, base / "Epic_flowsheets_cleaned" / FOLDER_NAME):
            if folder.is_dir() and any(MEMBER_RE.match(p.name) for p in folder.iterdir()):
                return folder
        if (base / ARCHIVE_NAME).is_file():
            return base / ARCHIVE_NAME
    expected = [str(c if c.name == ARCHIVE_NAME else c / ARCHIVE_NAME) for c in candidates]
    raise FileNotFoundError(
        f"No {ARCHIVE_NAME} (or unpacked {FOLDER_NAME}/flowsheet_part<N>.csv) found: expected it at one of "
        f"{expected}. The default spec MOVER converts the flowsheet measurements and needs this archive (the "
        "download fetches it; by hand, put it next to the EPIC_EMR folder). Pass its location as the stage "
        "option `archive` or set MOVER_FLOWSHEETS, or run spec=MOVER_EMR_only to convert the EMR tables "
        "without the measurements."
    )


def iter_members(source: Path) -> Iterator[tuple[str, IO[bytes]]]:
    """The CSV files of ``source`` (an archive or a folder), in their order there, as binary streams.

    An archive is streamed: nothing is unpacked to disk, and each member must be consumed before the
    next is yielded.
    """
    if source.is_dir():
        for fp in sorted(p for p in source.iterdir() if MEMBER_RE.match(p.name)):
            with open(fp, "rb") as fh:
                yield fp.name, fh
        return
    with tarfile.open(source, mode="r|gz") as tar:
        for member in tar:
            name = os.path.basename(member.name)
            if member.isfile() and MEMBER_RE.match(name):
                fh = tar.extractfile(member)
                if fh is not None:
                    yield name, fh


def _header(fh: IO[bytes]) -> list[str]:
    """The stripped column names of the CSV in ``fh``, which is left at the start of the file."""
    first = fh.peek(1 << 16) if hasattr(fh, "peek") else b""
    if not first:
        raise FlowsheetReadError("a CSV file is empty or cannot be peeked at")
    line = first.split(b"\n", 1)[0].decode("utf-8", "replace").rstrip("\r")
    return [name.strip().strip('"').strip() for name in line.split(",")]


def read_batches(fh: IO[bytes], name: str, block_size: int, counts: dict[str, int]) -> Iterator[pl.DataFrame]:
    """The rows of one CSV, in blocks, with the `REQUIRED_COLUMNS` as text under stripped names.

    Rows that do not parse (a wrong number of fields) are skipped and counted in ``counts``. Errors
    name the file and columns, never a value.
    """
    names = _header(fh)
    missing = [c for c in REQUIRED_COLUMNS if c not in names]
    if missing:
        raise FlowsheetReadError(f"{name} lacks the column(s) {missing}; its header has {len(names)} columns")
    column_names = [n if n else f"_unnamed_{i}" for i, n in enumerate(names)]
    if len(set(column_names)) != len(column_names):
        raise FlowsheetReadError(f"{name} has repeated column names")

    def skip(_row) -> str:
        counts["unparsed_rows"] = counts.get("unparsed_rows", 0) + 1
        return "skip"

    try:
        reader = pacsv.open_csv(
            fh,
            read_options=pacsv.ReadOptions(column_names=column_names, skip_rows=1, block_size=block_size),
            parse_options=pacsv.ParseOptions(newlines_in_values=True, invalid_row_handler=skip),
            convert_options=pacsv.ConvertOptions(
                include_columns=list(REQUIRED_COLUMNS),
                column_types=dict.fromkeys(REQUIRED_COLUMNS, pa.string()),
                strings_can_be_null=False,
                quoted_strings_can_be_null=False,
            ),
        )
        for batch in reader:
            yield pl.from_arrow(batch)
    except Exception as e:  # never echo the row that failed: pyarrow quotes it
        raise FlowsheetReadError(f"reading {name} failed ({type(e).__name__})") from None


def _stripped(column: str) -> pl.Expr:
    value = pl.col(column).str.strip_chars()
    return pl.when(value.str.len_chars() > 0).then(value)


def normalise(batch: pl.DataFrame) -> pl.DataFrame:
    """Strip the text columns (blank is null) and parse the time.

    Examples:
        >>> batch = pl.DataFrame({
        ...     "LOG_ID": ["l1", "l1"], "MRN": [" m1", "m2"], "FLO_NAME": ["Vital Signs  ", "x"],
        ...     "FLO_DISPLAY_NAME": ["BP", " "], "RECORDED_TIME": ["2020-01-02 08:00:00", "bad"],
        ...     "MEAS_VALUE": [" 120/80 ", ""], "UNITS": ["", " mL"],
        ... })
        >>> for row in normalise(batch).rows():
        ...     print(row)
        ('l1', 'm1', 'Vital Signs', 'BP', None, '120/80', True, datetime.datetime(2020, 1, 2, 8, 0))
        ('l1', 'm2', 'x', None, 'mL', None, True, None)
    """
    time_text = _stripped("RECORDED_TIME")
    return batch.select(
        _stripped("LOG_ID").alias("log_id"),
        _stripped("MRN").alias("mrn"),
        _stripped("FLO_NAME").alias("flo_name"),
        _stripped("FLO_DISPLAY_NAME").alias("display"),
        _stripped("UNITS").alias("units"),
        _stripped("MEAS_VALUE").alias("value"),
        time_text.is_not_null().alias("has_time"),
        time_text.str.to_datetime(TIME_FORMAT, time_unit="us", strict=False).alias("time"),
    )


def split_values(rows: pl.DataFrame, blood_pressure_items: pl.Series) -> tuple[pl.DataFrame, int]:
    """Turn ``value`` into a number (``num``) or a text (``text``); split blood pressures.

    Args:
        rows: Rows with ``item`` and a non-null, stripped ``value``.
        blood_pressure_items: The ids of the blood-pressure items.

    Returns:
        The rows with ``comp``, ``num`` and ``text`` instead of ``value`` (a split value gives two
        rows), and the number of negative parts dropped.

    Examples:
        >>> rows = pl.DataFrame({
        ...     "item": pl.Series([0, 0, 0, 1, 1, 0], dtype=pl.UInt32),
        ...     "value": ["120/80", "-1/-1", "Unable", "4/4", "3.5", "90/-1"],
        ... })
        >>> out, dropped = split_values(rows, pl.Series([0], dtype=pl.UInt32))
        >>> for row in out.sort("item", "comp", "num", "text", nulls_last=True).rows():
        ...     print(row)
        (0, 0, None, 'Unable')
        (0, 1, 90.0, None)
        (0, 1, 120.0, None)
        (0, 2, 80.0, None)
        (1, 0, 3.5, None)
        (1, 0, None, '4/4')
        >>> dropped
        3
    """
    others = [c for c in rows.columns if c != "value"]
    is_bp = pl.col("item").is_in(blood_pressure_items.implode())
    tagged = rows.with_columns(_split=is_bp & pl.col("value").str.contains(BLOOD_PRESSURE_VALUE_RE))
    parts = pl.col("value").str.extract_groups(BLOOD_PRESSURE_VALUE_RE)
    split = (
        tagged.filter("_split")
        .select(
            *others,
            pl.concat_list(
                parts.struct.field("1").cast(pl.Float64), parts.struct.field("2").cast(pl.Float64)
            ).alias("num"),
            pl.lit([1, 2], dtype=pl.List(pl.UInt8)).alias("comp"),
        )
        .explode("num", "comp")
    )
    kept = split.filter(pl.col("num") >= 0).with_columns(pl.lit(None, pl.String).alias("text"))
    is_number = pl.col("value").str.contains(NUMBER_RE)
    plain = tagged.filter(~pl.col("_split")).select(
        *others,
        pl.when(is_number).then(pl.col("value").cast(pl.Float64, strict=False)).alias("num"),
        pl.lit(0, pl.UInt8).alias("comp"),
        pl.when(~is_number).then(pl.col("value")).alias("text"),
    )
    columns = [*others, "comp", "num", "text"]
    return pl.concat([plain.select(columns), kept.select(columns)]), split.height - kept.height


# ------------------------------------------------------------------------------------------------
# Buckets
# ------------------------------------------------------------------------------------------------


class BucketWriter:
    """Hash-partitions rows by patient into ``n`` buckets of parquet files for one input file."""

    def __init__(self, root: Path, member: str, n: int, flush_rows: int):
        self.root, self.member, self.n, self.flush_rows = root, member, n, flush_rows
        self.buffers: dict[int, list[pa.Table]] = {}
        self.buffered: dict[int, int] = {}
        self.writers: dict[int, pq.ParquetWriter] = {}

    def path(self, bucket: int) -> Path:
        return self.root / f"bucket={bucket:04d}" / f"{self.member}.parquet"

    def add(self, rows: pl.DataFrame) -> None:
        keyed = rows.with_columns((pl.col("mrn").hash(seed=7) % self.n).cast(pl.Int32).alias("_bucket"))
        for (bucket,), part in keyed.partition_by("_bucket", as_dict=True).items():
            table = part.drop("_bucket").to_arrow().cast(BUCKET_SCHEMA)
            self.buffers.setdefault(bucket, []).append(table)
            self.buffered[bucket] = self.buffered.get(bucket, 0) + table.num_rows
            if self.buffered[bucket] >= self.flush_rows:
                self._flush(bucket)

    def _flush(self, bucket: int) -> None:
        tables = self.buffers.pop(bucket, [])
        self.buffered[bucket] = 0
        if not tables:
            return
        if bucket not in self.writers:
            fp = self.path(bucket)
            fp.parent.mkdir(parents=True, exist_ok=True)
            self.writers[bucket] = pq.ParquetWriter(fp.with_suffix(".tmp"), BUCKET_SCHEMA, compression="zstd")
        self.writers[bucket].write_table(pa.concat_tables(tables))

    def close(self) -> None:
        for bucket in list(self.buffers):
            self._flush(bucket)
        for bucket, writer in self.writers.items():
            writer.close()
            fp = self.path(bucket)
            os.replace(fp.with_suffix(".tmp"), fp)


def stream_to_buckets(
    source: Path, work_dir: Path, registry: ItemRegistry, options: Options, counts: dict[str, int]
) -> dict[str, Any]:
    """Phase 1: read every file of ``source`` once and write its usable rows to the buckets.

    Returns the per-file statistics. Files already done (a marker in ``work_dir``) are skipped, so an
    interrupted run resumes; the registry is restored from the marker of the last file done.
    """
    members_dir = work_dir / "members"
    members_dir.mkdir(parents=True, exist_ok=True)
    buckets_dir = work_dir / "buckets"
    pairs_dir = work_dir / "item_surgeries"
    pairs_dir.mkdir(parents=True, exist_ok=True)
    per_member: dict[str, Any] = {}
    for done in sorted(members_dir.glob("*.json")):
        state = json.loads(done.read_text())
        per_member[state["member"]] = state["counts"]
        for key, i in state["registry"]:
            registry.ids.setdefault(tuple(key), i)
    for key, i in registry.ids.items():
        if reason := registry.exclusion(key[0], key[1]):
            registry.excluded[i] = reason

    for name, fh in iter_members(source):
        if name in per_member:
            logger.info(f"{name}: done in an earlier run, skipped")
            continue
        t0 = time.time()
        member_counts: dict[str, int] = {}
        writer = BucketWriter(buckets_dir, name, options.n_buckets, options.flush_rows)
        pairs: list[pl.DataFrame] = []
        for n_batches, batch in enumerate(read_batches(fh, name, options.block_size, member_counts), 1):
            _add(member_counts, "rows", batch.height)
            rows = normalise(batch)
            ok = rows.filter(
                pl.col("mrn").is_not_null()
                & pl.col("flo_name").is_not_null()
                & pl.col("display").is_not_null()
            )
            _add(member_counts, "rows_without_patient_or_item", rows.height - ok.height)
            _add(member_counts, "rows_without_time", ok.filter(~pl.col("has_time")).height)
            _add(
                member_counts,
                "rows_with_unparsed_time",
                ok.filter(pl.col("time").is_null() & pl.col("has_time")).height,
            )
            ok = ok.filter(pl.col("time").is_not_null())
            items = registry.ids_for(ok.select("flo_name", "display", "units").unique())
            ok = ok.join(
                items,
                on=["flo_name", "display", "units"],
                how="left",
                nulls_equal=True,
                maintain_order="left",
            )
            pairs.append(ok.select("item", pl.col("log_id").hash(seed=3).alias("log_id")).unique())
            if len(pairs) >= 32:
                pairs = [pl.concat(pairs).unique()]
            excluded = pl.Series(list(registry.excluded), dtype=pl.UInt32)
            kept = ok.filter(~pl.col("item").is_in(excluded.implode()))
            _add(member_counts, "rows_of_excluded_items", ok.height - kept.height)
            with_value = kept.filter(pl.col("value").is_not_null())
            _add(member_counts, "rows_without_value", kept.height - with_value.height)
            bp = pl.Series(
                [i for (_, d, _), i in registry.ids.items() if is_blood_pressure_item(d)], dtype=pl.UInt32
            )
            values, dropped = split_values(with_value.select("mrn", "item", "time", "value"), bp)
            _add(member_counts, "blood_pressure_parts_negative", dropped)
            _add(member_counts, "rows_to_buckets", values.height)
            writer.add(values.select("mrn", "item", "comp", "time", "num", "text"))
            if n_batches % 50 == 0:
                logger.info(f"{name}: {member_counts['rows']:,} rows read ({time.time() - t0:.0f} s)")
        writer.close()
        member_counts["unparsed_rows"] = member_counts.get("unparsed_rows", 0)
        if pairs:
            pl.concat(pairs).unique().write_parquet(pairs_dir / f"{name}.parquet")
        state = {
            "member": name,
            "counts": member_counts,
            "registry": [[list(k), i] for k, i in registry.ids.items()],
            "seconds": round(time.time() - t0, 1),
        }
        _write_json(members_dir / f"{name}.json", state)
        per_member[name] = member_counts
        logger.info(f"{name}: {_shown(member_counts)} in {time.time() - t0:.0f} s")
    if not per_member:
        raise FlowsheetReadError(f"no flowsheet_part<N>.csv found in {source}")
    for member_counts in per_member.values():
        for k, v in member_counts.items():
            _add(counts, k, v)
    return per_member


def surgeries_per_item(work_dir: Path) -> pl.DataFrame:
    """The number of distinct surgeries (LOG_ID) each item was recorded for, over all files."""
    files = sorted((work_dir / "item_surgeries").glob("*.parquet"))
    return pl.scan_parquet(files).unique().group_by("item").agg(pl.len().alias("surgeries")).collect()


def dedupe_bucket(files: list[Path], kept_items: pl.Series) -> pl.DataFrame:
    """Phase 2: the distinct rows of one bucket's files, of the kept items only.

    Examples:
        >>> import tempfile
        >>> from datetime import datetime
        >>> rows = pl.DataFrame({
        ...     "mrn": ["a", "a", "a", "b"], "item": pl.Series([0, 0, 1, 0], dtype=pl.UInt32),
        ...     "comp": pl.Series([0, 0, 0, 0], dtype=pl.UInt8),
        ...     "time": [datetime(2020, 1, 1)] * 4, "num": [1.0, 1.0, 2.0, 1.0], "text": [None] * 4,
        ... })
        >>> with tempfile.TemporaryDirectory() as d:
        ...     files = [Path(d) / "p1.parquet", Path(d) / "p2.parquet"]
        ...     for fp in files:
        ...         rows.write_parquet(fp)
        ...     dedupe_bucket(files, pl.Series([0], dtype=pl.UInt32)).height
        2

        Patient `a`'s two copies of item 0 are one row, item 1 is not kept, and `b` keeps its row.
    """
    return (
        pl.scan_parquet(files)
        .filter(pl.col("item").is_in(kept_items.implode()))
        .unique()
        .sort("mrn", "time", "item", "comp")
        .collect()
    )


def text_value_stats(rows: pl.DataFrame) -> pl.DataFrame:
    """Per item and text value: the number of events and of patients (``rows`` of one bucket)."""
    return (
        rows.filter(pl.col("text").is_not_null())
        .group_by("item", "text")
        .agg(pl.len().alias("events"), pl.col("mrn").n_unique().alias("patients"))
    )


def value_codes(stats: pl.DataFrame, items: pl.DataFrame, min_patients: int) -> pl.DataFrame:
    """Choose the text values that become part of the code.

    Args:
        stats: Per ``item`` and ``text``: ``events`` and ``patients`` (over all buckets).
        items: The item frame of `ItemRegistry.frame`.
        min_patients: The fewest patients a category must be recorded for.

    Returns:
        ``item`` and ``text`` of the categories. A date or a time of day is never one, and neither is a
        text that would read as a unit of the same item's numeric codes (``UNK``, a recorded unit) or as
        a blood-pressure component.

    Examples:
        >>> stats = pl.DataFrame({
        ...     "item": pl.Series([0, 0, 0, 0, 0, 1], dtype=pl.UInt32),
        ...     "text": ["Nasal cannula", "rare", "03/14/21", "UNK", "Room air", "mL"],
        ...     "events": [900, 5, 400, 300, 100, 50], "patients": [300, 3, 200, 100, 25, 40],
        ... })
        >>> items = pl.DataFrame({
        ...     "item": pl.Series([0, 1], dtype=pl.UInt32), "FLO_NAME": ["V", "V"],
        ...     "FLO_DISPLAY_NAME": ["O2 Device", "O2 Device"], "UNITS": [None, "mL"],
        ... })
        >>> sorted(value_codes(stats, items, 20)["text"])
        ['Nasal cannula', 'Room air']
    """
    # A category's code, MEASUREMENT//<name>//<display>//<text>, must not be one of the item's
    # numeric codes, MEASUREMENT//<name>//<display>//<unit or UNK>, or read as a component.
    tokens = items.select(
        "FLO_NAME", "FLO_DISPLAY_NAME", pl.col("UNITS").fill_null("UNK").alias("text")
    ).vstack(
        items.select("FLO_NAME", "FLO_DISPLAY_NAME")
        .unique()
        .join(pl.DataFrame({"text": ["UNK", *COMPONENTS.values()]}), how="cross")
    )
    reserved = items.select("item", "FLO_NAME", "FLO_DISPLAY_NAME").join(
        tokens, on=["FLO_NAME", "FLO_DISPLAY_NAME"]
    )
    return (
        stats.filter((pl.col("patients") >= min_patients) & ~pl.col("text").str.contains(DATE_OR_TIME_RE))
        .join(reserved.select("item", "text"), on=["item", "text"], how="anti")
        .select("item", "text")
    )


def finalise_bucket(
    rows: pl.DataFrame, items: pl.DataFrame, categories: pl.DataFrame
) -> tuple[pl.DataFrame, dict[str, int]]:
    """Phase 3: the output rows of one deduplicated bucket, and how many text values were dropped.

    Examples:
        >>> from datetime import datetime
        >>> rows = pl.DataFrame({
        ...     "mrn": ["a"] * 5,
        ...     "item": pl.Series([0, 0, 0, 0, 1], dtype=pl.UInt32),
        ...     "comp": pl.Series([0, 0, 0, 0, 2], dtype=pl.UInt8),
        ...     "time": [datetime(2020, 1, 1)] * 5,
        ...     "num": [None, None, None, 98.6, 70.0],
        ...     "text": ["Nasal cannula", "20 G", "pt said hi", None, None],
        ... })
        >>> items = pl.DataFrame({
        ...     "item": pl.Series([0, 1], dtype=pl.UInt32),
        ...     "FLO_NAME": ["V", "V"],
        ...     "FLO_DISPLAY_NAME": ["Temp", "BP"],
        ...     "UNITS": [None, None],
        ...     "UNIT": ["°F", None],
        ... })
        >>> cats = pl.DataFrame({"item": pl.Series([0], dtype=pl.UInt32), "text": ["Nasal cannula"]})
        >>> out, dropped = finalise_bucket(rows, items, cats)
        >>> shown = ["FLO_DISPLAY_NAME", "COMPONENT", "VALUE_CODE", "NUMERIC_VALUE", "TEXT_VALUE", "UNIT"]
        >>> for row in out.select(shown).rows():
        ...     print(row)
        ('Temp', None, 'Nasal cannula', None, None, None)
        ('Temp', None, None, None, '20 G', '°F')
        ('Temp', None, None, 98.6, None, '°F')
        ('BP', 'DIASTOLIC', None, 70.0, None, 'mmHg')
        >>> dropped
        {'text_values_dropped_as_free_text': 1}

        A category has no unit; the rare free text is dropped; a blood-pressure part is in mmHg.
    """
    categories = categories.with_columns(pl.lit(True).alias("_category"))
    tagged = rows.join(categories, on=["item", "text"], how="left", maintain_order="left").with_columns(
        pl.col("_category").fill_null(False)
    )
    is_text = pl.col("text").is_not_null()
    free_text = is_text & ~pl.col("_category") & ~pl.col("text").str.contains(STRUCTURED_TEXT_RE)
    n_free = tagged.filter(free_text).height
    out = (
        tagged.filter(~free_text)
        .join(
            items.select("item", "FLO_NAME", "FLO_DISPLAY_NAME", "UNITS", "UNIT"),
            on="item",
            how="left",
            maintain_order="left",
        )
        .select(
            pl.col("mrn").alias("MRN"),
            "FLO_NAME",
            "FLO_DISPLAY_NAME",
            "UNITS",
            pl.col("comp")
            .replace_strict(COMPONENTS, default=None, return_dtype=pl.String)
            .alias("COMPONENT"),
            pl.when("_category").then(pl.col("text")).alias("VALUE_CODE"),
            pl.col("time").alias("RECORDED_TIME"),
            pl.col("num").alias("NUMERIC_VALUE"),
            pl.when(~pl.col("_category")).then(pl.col("text")).alias("TEXT_VALUE"),
            pl.when(~pl.col("_category"))
            .then(
                pl.when(pl.col("comp") > 0)
                .then(pl.col("UNIT").fill_null(BLOOD_PRESSURE_UNIT))
                .otherwise("UNIT")
            )
            .alias("UNIT"),
        )
    )
    return out, {"text_values_dropped_as_free_text": n_free}


# ------------------------------------------------------------------------------------------------
# The whole stage
# ------------------------------------------------------------------------------------------------


def fingerprint(source: Path, options: Options) -> dict[str, Any]:
    """What identifies an output: the input's files (names, sizes, times) and the options."""
    if source.is_dir():
        files = sorted(p for p in source.iterdir() if MEMBER_RE.match(p.name))
    else:
        files = [source]
    stats = [(p.name, p.stat().st_size, p.stat().st_mtime_ns) for p in files]
    return {
        "format_version": FORMAT_VERSION,
        "input": hashlib.sha256(json.dumps(stats).encode()).hexdigest(),
        "options": options.fingerprint_part(),
    }


def build(source: Path, out_dir: Path, options: Options, work_dir: Path | None = None) -> dict[str, Any]:
    """Write the flowsheet shards of ``source`` to ``out_dir/flowsheets`` and return the summary.

    If ``out_dir`` already holds the shards of the same input and options (`DONE_MARKER`), nothing is
    done. The buckets live in ``work_dir`` (default ``out_dir/_work``) and are deleted at the end; an
    interrupted run resumes from the input files it had finished.
    """
    out_dir = Path(out_dir)
    marker = out_dir / DONE_MARKER
    fp = fingerprint(source, options)
    if marker.is_file() and json.loads(marker.read_text()).get("fingerprint") == fp:
        logger.info(f"{out_dir / TABLE} holds the flowsheets of this input and these options; reused")
        return json.loads((out_dir / SUMMARY_FILE).read_text())
    marker.unlink(missing_ok=True)
    work_dir = Path(work_dir) if work_dir else out_dir / "_work"
    # The buckets of an interrupted run are resumed only by the same polars: a patient's bucket is a polars
    # hash, which another version may compute differently.
    state = {**fp, "polars": pl.__version__, "n_buckets": options.n_buckets}
    state_fp = work_dir / "fingerprint.json"
    if state_fp.is_file() and json.loads(state_fp.read_text()) != state:
        shutil.rmtree(work_dir)
    work_dir.mkdir(parents=True, exist_ok=True)
    _write_json(state_fp, state)

    t0 = time.time()
    counts: dict[str, int] = {}
    registry = ItemRegistry(keep_formula_summaries=options.keep_formula_summaries)
    logger.info(f"Reading the flowsheets from {source} into {options.n_buckets} buckets")
    stream_to_buckets(source, work_dir, registry, options, counts)
    t_read = time.time() - t0
    logger.info(f"Read {counts.get('rows', 0):,} rows in {t_read:.0f} s: {_shown(counts)}")

    items = (
        registry.frame()
        .join(surgeries_per_item(work_dir), on="item", how="left")
        .with_columns(pl.col("surgeries").fill_null(0))
    )
    items = items.with_columns(
        pl.when(pl.col("excluded").is_null() & (pl.col("surgeries") < options.min_surgeries))
        .then(pl.lit("rare"))
        .otherwise(pl.col("excluded"))
        .alias("excluded")
    )
    kept_items = items.filter(pl.col("excluded").is_null())["item"]
    reasons = items.group_by("excluded").len().sort("excluded", nulls_last=True)
    logger.info(f"Items: {items.height:,}; by reason left out (null: kept): {reasons.rows()}")

    # Phase 2: deduplicate each bucket; gather the text values' counts.
    dedup_dir = work_dir / "dedup"
    dedup_dir.mkdir(exist_ok=True)
    stats: list[pl.DataFrame] = []
    events_per_item: list[pl.DataFrame] = []
    for bucket_dir in sorted((work_dir / "buckets").glob("bucket=*")):
        files = sorted(bucket_dir.glob("*.parquet"))
        rows = dedupe_bucket(files, kept_items)
        rows.write_parquet(dedup_dir / f"{bucket_dir.name}.parquet")
        stats.append(text_value_stats(rows))
        events_per_item.append(rows.group_by("item").len())
        _add(counts, "distinct_rows", rows.height)
        shutil.rmtree(bucket_dir)
    t_dedup = time.time() - t0 - t_read
    logger.info(f"Deduplicated to {counts.get('distinct_rows', 0):,} rows in {t_dedup:.0f} s")

    text_stats = (
        pl.concat(stats).group_by("item", "text").agg(pl.sum("events"), pl.sum("patients"))
        if stats
        else pl.DataFrame(
            schema={"item": pl.UInt32, "text": pl.String, "events": pl.UInt32, "patients": pl.UInt32}
        )
    )
    categories = value_codes(text_stats, items, options.min_value_patients)
    counts["value_codes"] = categories.height
    counts["items_with_value_codes"] = categories["item"].n_unique()

    # Phase 3: the output shards.
    table_dir = out_dir / TABLE
    if table_dir.exists():
        shutil.rmtree(table_dir)
    table_dir.mkdir(parents=True)
    families = []
    for i, fp_dedup in enumerate(sorted(dedup_dir.glob("*.parquet"))):
        out, dropped = finalise_bucket(pl.read_parquet(fp_dedup), items, categories)
        for k, v in dropped.items():
            _add(counts, k, v)
        tmp = table_dir / f".part-{i:04d}.parquet"
        pq.write_table(out.to_arrow().cast(OUTPUT_SCHEMA), tmp, compression="zstd", row_group_size=1 << 20)
        os.replace(tmp, table_dir / f"part-{i:04d}.parquet")
        families.append(
            out.select(
                pl.when(pl.col("VALUE_CODE").is_not_null())
                .then(pl.lit("value code"))
                .when(pl.col("COMPONENT").is_not_null())
                .then(pl.lit("blood pressure part"))
                .when(pl.col("NUMERIC_VALUE").is_not_null())
                .then(pl.lit("numeric"))
                .otherwise(pl.lit("text_value"))
                .alias("kind")
            )
            .group_by("kind")
            .len()
        )
        _add(counts, "events", out.height)
        fp_dedup.unlink()
    shutil.rmtree(work_dir)

    by_kind = pl.concat(families).group_by("kind").agg(pl.sum("len")).sort("kind") if families else None
    per_item = (
        items.join(
            pl.concat(events_per_item).group_by("item").agg(pl.sum("len").alias("distinct_rows")),
            on="item",
            how="left",
        )
        .drop("item")
        .sort("surgeries", descending=True)
    )
    summary = {
        "fingerprint": fp,
        "counts": counts,
        "events_by_kind": dict(by_kind.rows()) if by_kind is not None else {},
        "items": {
            "total": items.height,
            "kept": int(kept_items.len()),
            "by_reason_left_out": {str(k): int(v) for k, v in reasons.rows() if k is not None},
        },
        "seconds": {"read": round(t_read), "dedupe": round(t_dedup), "total": round(time.time() - t0)},
        "options": asdict(options),
    }
    per_item.write_parquet(out_dir / "flowsheet_items.parquet")
    _write_json(out_dir / SUMMARY_FILE, summary)
    _write_json(marker, {"fingerprint": fp})
    logger.info(
        f"Wrote {counts.get('events', 0):,} flowsheet events to {table_dir} in {time.time() - t0:.0f} s: "
        f"{_shown(summary['events_by_kind'])}"
    )
    return summary


def _add(counts: dict[str, int], key: str, n: int) -> None:
    counts[key] = counts.get(key, 0) + int(n)


def _shown(counts: dict[str, Any]) -> dict[str, Any]:
    """``counts`` for a log line: counts from 1 to 10 are not given as numbers (a log may be shared)."""
    return {
        k: (v if not isinstance(v, int) or v == 0 or v > 10 else "fewer than 11") for k, v in counts.items()
    }


def _write_json(fp: Path, obj: Any) -> None:
    tmp = fp.with_name(f".{fp.name}.tmp")
    tmp.write_text(json.dumps(obj, indent=1, default=str))
    os.replace(tmp, fp)


def link_tree(src: Path, dest: Path) -> None:
    """Hardlink (or copy) the shards and the summary of ``src`` into ``dest``."""
    for fp in [*sorted((src / TABLE).glob("*.parquet")), src / SUMMARY_FILE, src / "flowsheet_items.parquet"]:
        target = dest / fp.relative_to(src)
        target.parent.mkdir(parents=True, exist_ok=True)
        target.unlink(missing_ok=True)
        try:
            os.link(fp, target)
        except OSError:
            shutil.copy2(fp, target)


DEFAULT_CONFIG = {
    "archive": None,
    "cache_dir": None,
    **{k: v for k, v in asdict(Options()).items() if k not in {"block_size", "flush_rows"}},
}


def run_stage(stage_cfg: Any, input_dir: Path) -> dict[str, Any]:
    """The stage's work, on its config: find the input, build (or reuse) the shards, link them.

    The input is the option ``archive``, else ``$MOVER_FLOWSHEETS``, else found in ``input_dir`` or one of
    the three folders above it (`find_source`). With the option ``cache_dir`` (or
    ``$MOVER_FLOWSHEETS_CACHE``) the shards are built there, or reused from there if they were built from
    the same input with the same options, and linked into the stage's output dir, so that a later run (the
    stage's own output is deleted with the other intermediates) does not stream the archive again.
    """
    archive = stage_cfg.get("archive") or os.environ.get("MOVER_FLOWSHEETS")
    search = [input_dir, *list(input_dir.parents)[:3]]
    source = find_source(archive, search)
    options = Options(**{k: stage_cfg.get(k, v) for k, v in asdict(Options()).items() if k in DEFAULT_CONFIG})
    out_dir = Path(stage_cfg.output_dir)
    cache = stage_cfg.get("cache_dir") or os.environ.get("MOVER_FLOWSHEETS_CACHE")
    if cache:
        summary = build(source, Path(cache), options)
        link_tree(Path(cache), out_dir)
        return summary
    return build(source, out_dir, options)


def _main(cfg) -> None:
    """Write the flowsheet shards for the spec to read (worker 0 only)."""
    if cfg.worker != 0:
        return
    run_stage(cfg.stage_cfg, Path(cfg.input_dir))


# The stage is registered when the module is imported as itself (through its entry point), not when it
# runs as `python -m MOVER_MEDS.flowsheets`: MEDS-Transforms rejects a second registration from `__main__`.
# `main` must not exist before it is registered: the registration checks that the entry point cannot be
# loaded yet, which is how it knows the entry point is this stage.
if __name__ != "__main__":
    try:
        from MEDS_transforms.stages import Stage
    except ModuleNotFoundError as error:  # pragma: no cover - depends on the environment
        if error.name != "MEDS_transforms":
            raise
        main = _main
    else:
        main = Stage.register(
            main_fn=_main, stage_name=STAGE_NAME, is_metadata=False, default_config=DEFAULT_CONFIG
        )


def cli(argv: list[str] | None = None) -> int:
    """Build the flowsheet shards outside a MEDS-Extract run (e.g. once, as the stage's ``cache_dir``)."""
    parser = argparse.ArgumentParser(prog="python -m MOVER_MEDS.flowsheets", description=cli.__doc__)
    parser.add_argument("source", help=f"{ARCHIVE_NAME}, or a folder holding it or the unpacked CSVs")
    parser.add_argument("out_dir", help="where to write flowsheets/*.parquet and the summary")
    parser.add_argument("--work-dir", help="where to put the temporary buckets (default: OUT_DIR/_work)")
    for name, default in asdict(Options()).items():
        flag = f"--{name.replace('_', '-')}"
        if isinstance(default, bool):
            parser.add_argument(flag, action=argparse.BooleanOptionalAction, default=default)
        else:
            parser.add_argument(flag, type=type(default), default=default)
    args = parser.parse_args(argv)
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    options = Options(**{k: getattr(args, k) for k in asdict(Options())})
    source = find_source(args.source, [])
    build(source, Path(args.out_dir), options, Path(args.work_dir) if args.work_dir else None)
    return 0


if __name__ == "__main__":
    raise SystemExit(cli())
