"""The ``mover_time_at_last_event`` post-stage: records without a time at each subject's last event.

The opt-in billing tables, `patient_coding` (billing codes) and `patient_history` (the diagnoses in the
patient's record), have no time and name no stay or surgery: a code in them describes the patient's whole
record. The spec extracts their events without a time, as placeholders, and this stage, which runs after
MEDS-Extract has written the finished cohort, gives each of them the time of its subject's **last event of
any other kind** in the extracted data: the latest time among the subject's events whose code has none of
the prefixes ``code_prefixes`` and is not ``MEDS_BIRTH`` (an estimate, never the end of a record). It is
computed from the cohort itself, after extraction, so it stays the subject's last event whatever other
tables the spec adds (the flowsheet measurements of ``MOVER_full``, say). No event of the subject then lies
after these events, and a prediction made before them never sees them.

A subject without such an event keeps none of these events: they are dropped and counted. Each shard that
has them is sorted by subject and time again, the moved events after the subject's other events at that
time, and rewritten in place with its schema. Nothing else changes: the codes, ``metadata/`` and the other
events are as MEDS-Extract wrote them. Running the stage twice changes nothing. A run that skips it
(``skip_stages=[mover_time_at_last_event]``) leaves these events static, visible at every time: do not skip
it.

The spec declares it as its first post-stage::

    etl:
      post_stages:
        - mover_time_at_last_event
        - sumeds_link_unit_siblings: ...

MEDS-Extract runs post-stages on the finished cohort (``data_input_dir`` is its ``data/``); it calls them
metadata stages, as they run once, not per shard.
"""

from __future__ import annotations

import logging
import os
from pathlib import Path
from typing import Any

import polars as pl
import pyarrow.parquet as pq

logger = logging.getLogger(__name__)

STAGE_NAME = "mover_time_at_last_event"
#: The code prefixes of the events this stage places: those of the opt-in billing tables.
DEFAULT_CODE_PREFIXES = ("BILLING//", "DIAGNOSIS_HISTORY//")
DEFAULT_CONFIG: dict[str, Any] = {"code_prefixes": list(DEFAULT_CODE_PREFIXES)}
#: An estimated time that is never the end of a record.
NOT_AN_ANCHOR = ("MEDS_BIRTH",)


def _is_placed(prefixes: tuple[str, ...]) -> pl.Expr:
    return pl.any_horizontal(pl.col("code").str.starts_with(p) for p in prefixes)


def time_at_last_event(
    events: pl.DataFrame, prefixes: tuple[str, ...] = DEFAULT_CODE_PREFIXES
) -> tuple[pl.DataFrame, dict[str, int]]:
    """Give the events whose code starts with one of `prefixes` the time of their subject's last other event.

    Args:
        events: A MEDS data shard, sorted by `subject_id` and `time`.
        prefixes: The code prefixes of the events to place.

    Returns:
        The shard with those events at their subject's last other event (dropped where the subject has
        none), sorted by `subject_id` and `time`, the placed events last at their time; and the counts
        `placed`, `subjects` (with placed events), `dropped` and `subjects_dropped`.

    Examples:
        >>> from datetime import datetime
        >>> t = [datetime(2020, 1, d) for d in range(1, 6)]
        >>> events = pl.DataFrame({
        ...     "subject_id": [1, 1, 1, 1, 1, 2, 2, 3, 3],
        ...     "time": [None, None, t[0], t[3], t[1], None, t[2], None, t[0]],
        ...     "code": ["SEX//F", "BILLING//A", "MEDS_BIRTH", "LAB//x", "MEASUREMENT//y", "BILLING//B",
        ...              "MEDS_BIRTH", "SEX//M", "LAB//z"],
        ... })
        >>> out, counts = time_at_last_event(events)
        >>> out
        shape: (8, 3)
        ┌────────────┬─────────────────────┬────────────────┐
        │ subject_id ┆ time                ┆ code           │
        │ ---        ┆ ---                 ┆ ---            │
        │ i64        ┆ datetime[μs]        ┆ str            │
        ╞════════════╪═════════════════════╪════════════════╡
        │ 1          ┆ null                ┆ SEX//F         │
        │ 1          ┆ 2020-01-01 00:00:00 ┆ MEDS_BIRTH     │
        │ 1          ┆ 2020-01-02 00:00:00 ┆ MEASUREMENT//y │
        │ 1          ┆ 2020-01-04 00:00:00 ┆ LAB//x         │
        │ 1          ┆ 2020-01-04 00:00:00 ┆ BILLING//A     │
        │ 2          ┆ 2020-01-03 00:00:00 ┆ MEDS_BIRTH     │
        │ 3          ┆ null                ┆ SEX//M         │
        │ 3          ┆ 2020-01-01 00:00:00 ┆ LAB//z         │
        └────────────┴─────────────────────┴────────────────┘
        >>> counts
        {'placed': 1, 'subjects': 1, 'dropped': 1, 'subjects_dropped': 1}

        Subject 1's billing code goes to its lab result, its last event; subject 2 has no event but its
        birth, so its billing code is dropped. Placing them again changes nothing:

        >>> time_at_last_event(out)[0].equals(out)
        True
    """
    placed = _is_placed(prefixes)
    anchor = ~placed & ~pl.col("code").is_in(NOT_AN_ANCHOR) & pl.col("time").is_not_null()
    last = events.filter(anchor).group_by("subject_id").agg(pl.col("time").max().alias("_last"))
    moved = (
        events.filter(placed)
        .join(last, on="subject_id", how="left")
        .with_columns(pl.col("_last").alias("time"))
        .select(events.columns)
        .unique(maintain_order=True)
    )
    kept = moved.filter(pl.col("time").is_not_null())
    lost = moved.filter(pl.col("time").is_null())
    out = pl.concat([events.filter(~placed), kept]).sort("subject_id", "time", maintain_order=True)
    counts = {
        "placed": kept.height,
        "subjects": kept["subject_id"].n_unique(),
        "dropped": lost.height,
        "subjects_dropped": lost["subject_id"].n_unique(),
    }
    return out, counts


def place_in_cohort(data_dir: Path, prefixes: tuple[str, ...] = DEFAULT_CODE_PREFIXES) -> dict[str, int]:
    """Run `time_at_last_event` on every shard of `data_dir` that has such events; rewrite them in place.

    Returns the counts of `time_at_last_event`, summed over the shards, and `shards`, the shards rewritten.
    The log line gives them, counts from 1 to 19 not as numbers (a log may be shared).
    """
    totals = {"shards": 0, "placed": 0, "subjects": 0, "dropped": 0, "subjects_dropped": 0}
    for fp in sorted(Path(data_dir).rglob("*.parquet")):
        n = pl.scan_parquet(fp).filter(_is_placed(prefixes)).select(pl.len()).collect().item()
        if not n:
            continue
        table = pq.read_table(fp)
        out, counts = time_at_last_event(pl.from_arrow(table), prefixes)
        tmp = fp.with_name(f".{fp.name}.tmp")
        pq.write_table(out.to_arrow().select(table.schema.names).cast(table.schema), tmp)
        os.replace(tmp, fp)
        totals["shards"] += 1
        for key, value in counts.items():
            totals[key] += value
    shown = {k: (v if v == 0 or v >= 20 else "fewer than 20") for k, v in totals.items()}
    logger.info(
        f"Events with the code prefixes {list(prefixes)} placed at the last other event of their subject "
        f"(dropped: the subject has no other timed event): {shown}"
    )
    return totals


def _main(cfg: Any) -> None:
    """Place the events of the cohort's untimed tables at their subject's last event (worker 0 only)."""
    if cfg.worker != 0:
        return
    prefixes = tuple(str(p) for p in cfg.stage_cfg.get("code_prefixes", DEFAULT_CODE_PREFIXES))
    place_in_cohort(Path(cfg.stage_cfg.data_input_dir), prefixes)


try:
    from MEDS_transforms.stages import Stage
except ModuleNotFoundError as error:  # pragma: no cover - depends on the environment
    if error.name != "MEDS_transforms":
        raise
    main = _main
else:
    main = Stage.register(
        main_fn=_main, stage_name=STAGE_NAME, is_metadata=True, default_config=DEFAULT_CONFIG
    )
