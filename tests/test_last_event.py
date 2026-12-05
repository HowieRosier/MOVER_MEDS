"""The `mover_time_at_last_event` post-stage on synthetic MEDS shards.

The end-to-end placement of the billing and history events is checked in `test_with_billing.py`.
"""

import doctest
from datetime import datetime
from pathlib import Path

import polars as pl
import pyarrow as pa
import pyarrow.parquet as pq

from MOVER_MEDS import last_event


def test_docstring_examples():
    result = doctest.testmod(last_event)
    assert result.attempted > 0 and result.failed == 0


def _shard(rows: list[tuple]) -> pa.Table:
    schema = pa.schema(
        [
            ("subject_id", pa.int64()),
            ("time", pa.timestamp("us")),
            ("code", pa.string()),
            ("numeric_value", pa.float32()),
            ("text_value", pa.string()),
        ]
    )
    return pa.Table.from_pylist(
        [dict(zip(schema.names, r, strict=True)) for r in rows],
        schema=schema,
    )


def test_shards_are_rewritten_in_place_with_their_schema(tmp_path: Path):
    t = [datetime(2020, 1, d) for d in range(1, 6)]
    data = tmp_path / "data" / "train"
    data.mkdir(parents=True)
    with_codes = _shard(
        [
            (1, None, "BILLING//ICD10CM//X", None, None),
            (1, None, "DIAGNOSIS_HISTORY//NAME//Y", None, None),
            (1, t[0], "MEDS_BIRTH", None, None),
            (1, t[1], "MEASUREMENT//a", 1.5, None),
            (1, t[4], "LAB//b", None, "pos"),
            (2, None, "SEX//F", None, None),
            (2, t[2], "LAB//b", 2.0, None),
        ]
    )
    without = _shard([(3, t[3], "LAB//b", 1.0, None)])
    pq.write_table(with_codes, data / "0.parquet")
    pq.write_table(without, data / "1.parquet")
    untouched = (data / "1.parquet").stat().st_mtime_ns

    totals = last_event.place_in_cohort(tmp_path / "data")
    assert totals == {"shards": 1, "placed": 2, "subjects": 1, "dropped": 0, "subjects_dropped": 0}
    out = pq.read_table(data / "0.parquet")
    assert out.schema == with_codes.schema
    assert pl.from_arrow(out).select("subject_id", "time", "code").rows() == [
        (1, t[0], "MEDS_BIRTH"),
        (1, t[1], "MEASUREMENT//a"),
        (1, t[4], "LAB//b"),
        (1, t[4], "BILLING//ICD10CM//X"),
        (1, t[4], "DIAGNOSIS_HISTORY//NAME//Y"),
        (2, None, "SEX//F"),
        (2, t[2], "LAB//b"),
    ]
    assert (data / "1.parquet").stat().st_mtime_ns == untouched
    assert not list(data.glob(".*"))  # no temporary file left
    # A second run changes nothing.
    last_event.place_in_cohort(tmp_path / "data")
    assert pq.read_table(data / "0.parquet").equals(out)


def test_the_log_line_hides_small_counts(tmp_path: Path, caplog):
    data = tmp_path / "data"
    data.mkdir()
    pq.write_table(
        _shard([(1, None, "BILLING//A", None, None), (1, datetime(2020, 1, 1), "LAB//b", None, None)]),
        data / "0.parquet",
    )
    with caplog.at_level("INFO", logger="MOVER_MEDS.last_event"):
        last_event.place_in_cohort(data)
    (line,) = [r.getMessage() for r in caplog.records]
    assert "'placed': 'fewer than 20'" in line and "'dropped': 0" in line
