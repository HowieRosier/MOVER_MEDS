"""The `mover_flowsheets` pre-stage on a small, fully synthetic flowsheet archive.

The archive has the layout of MOVER's `Epic_flowsheets_cleaned.tar.gz` (CSV files
`flowsheets_cleaned/flowsheet_part<N>.csv`, an unnamed index column first, CRLF line ends) and its quirks:
names and values padded with blanks, blood pressures written `n/n` with negative placeholders, rows repeated
under every surgery of a stay and across files, outcome and free-text items. Every value is made up.
"""

import doctest
import io
import json
import subprocess
import sys
import tarfile
from pathlib import Path

import polars as pl
import pytest

from MOVER_MEDS import flowsheets as fs

HEADER = ",LOG_ID, MRN ,FLO_NAME,FLO_DISPLAY_NAME,RECORD_TYPE,RECORDED_TIME,MEAS_VALUE,UNITS"

#: Five patients; `p1` has two surgeries in one stay, so its rows come twice.
PATIENTS = [f"p{i}" for i in range(1, 6)]


def _rows(log_id: str, mrn: str, t: str) -> list[list[str]]:
    """The rows one surgery of patient `mrn` gets at time `t`."""
    return [
        [log_id, mrn, "Vital Signs  ", " SpO2", "PRE-OP", t, " 98 ", "%"],
        [log_id, mrn, "Vital Signs", "BP", "PRE-OP", t, "120/80", ""],
        [log_id, mrn, "Vital Signs", "Temp", "PRE-OP", t, "98.6", " "],
        [log_id, mrn, "Vital Signs", "O2 Device", "PRE-OP", t, "Nasal cannula", ""],
        [log_id, mrn, "Complication/Disposition", "OR COMPLICATIONS", "POST-OP", t, "None", ""],
        [log_id, mrn, "Complication/Disposition", "Disposition", "POST-OP", t, "PACU", ""],
        [log_id, mrn, "Vital Signs", "Observations", "PRE-OP", t, "a free-text note", ""],
        [log_id, mrn, "Custom Formula Data", "Max Systolic", "", t, "130", ""],
    ]


def _parts() -> dict[str, list[list[str]]]:
    part1, part2 = [], []
    for i, mrn in enumerate(PATIENTS):
        part1 += _rows(f"L{i}", mrn, "2020-01-02 08:00:00")
        part2 += _rows(f"L{i}", mrn, "2020-01-02 09:00:00")
    # p1's second surgery of the same stay repeats its rows, in the other file.
    part2 += _rows("L9", "p1", "2020-01-02 08:00:00")
    # A rare item (one surgery), a negative placeholder, a rare free text, a date, a blank value, a row
    # without a parseable time, and a rare short text that starts like a number.
    part2 += [
        ["L1", "p2", "Data", "Rare Item", "", "2020-01-02 08:00:00", "5", ""],
        ["L1", "p2", "Vital Signs", "BP", "", "2020-01-02 10:00:00", "-1/-1", ""],
        ["L1", "p2", "Vital Signs", "O2 Device", "", "2020-01-02 10:00:00", "patient says hello", ""],
        ["L1", "p2", "Vital Signs", "O2 Device", "", "2020-01-02 11:00:00", "03/14/21", ""],
        ["L1", "p2", "Vital Signs", "O2 Device", "", "2020-01-02 12:00:00", "  ", ""],
        ["L1", "p2", "Vital Signs", "SpO2", "", "yesterday", "97", "%"],
        ["L1", "p2", "Vital Signs", "O2 Device", "", "2020-01-02 13:00:00", "2 L", ""],
    ]
    return {"flowsheet_part1.csv": part1, "flowsheet_part2.csv": part2}


def _csv(rows: list[list[str]]) -> bytes:
    lines = [HEADER] + [",".join([str(i), *row]) for i, row in enumerate(rows)]
    return ("\r\n".join(lines) + "\r\n").encode()


@pytest.fixture(scope="module")
def archive(tmp_path_factory) -> Path:
    fp = tmp_path_factory.mktemp("download") / fs.ARCHIVE_NAME
    with tarfile.open(fp, "w:gz") as tar:
        for name, rows in _parts().items():
            data = _csv(rows)
            info = tarfile.TarInfo(f"{fs.FOLDER_NAME}/{name}")
            info.size = len(data)
            tar.addfile(info, io.BytesIO(data))
    return fp


def test_docstring_examples():
    result = doctest.testmod(fs)
    assert result.attempted > 0 and result.failed == 0


OPTIONS = fs.Options(min_surgeries=2, min_value_patients=3, n_buckets=4, flush_rows=3)


@pytest.fixture(scope="module")
def built(archive: Path, tmp_path_factory) -> tuple[Path, dict]:
    out = tmp_path_factory.mktemp("built")
    summary = fs.build(fs.find_source(None, [archive.parent]), out, OPTIONS)
    return out, summary


@pytest.fixture(scope="module")
def rows(built) -> pl.DataFrame:
    out, _ = built
    return pl.read_parquet(sorted((out / fs.TABLE).glob("*.parquet")))


def test_layout(built, rows: pl.DataFrame):
    out, summary = built
    assert sorted(p.name for p in (out / fs.TABLE).iterdir()) == [f"part-{i:04d}.parquet" for i in range(4)]
    assert not (out / "_work").exists(), "the buckets must be deleted"
    assert pl.read_parquet_schema(next((out / fs.TABLE).glob("*.parquet"))) == pl.Schema(
        pl.from_arrow(fs.OUTPUT_SCHEMA.empty_table()).schema
    )
    assert json.loads((out / fs.DONE_MARKER).read_text())["fingerprint"] == summary["fingerprint"]
    assert summary["counts"]["events"] == rows.height


def test_names_and_values_are_stripped(rows: pl.DataFrame):
    spo2 = rows.filter(pl.col("FLO_DISPLAY_NAME") == "SpO2")
    assert spo2["FLO_NAME"].unique().to_list() == ["Vital Signs"]
    assert spo2["UNITS"].unique().to_list() == ["%"]
    assert spo2["NUMERIC_VALUE"].unique().to_list() == [98.0]
    assert rows.filter(pl.col("FLO_DISPLAY_NAME") == "Temp")["UNITS"].null_count() == 10


def test_deduplicated_across_surgeries_and_files(rows: pl.DataFrame):
    # Two times per patient; p1's second surgery adds nothing.
    spo2 = rows.filter(pl.col("FLO_DISPLAY_NAME") == "SpO2")
    assert spo2.height == 10
    assert spo2.group_by("MRN").len()["len"].to_list() == [2] * 5
    assert rows.unique().height == rows.height


def test_blood_pressure_is_split(rows: pl.DataFrame):
    bp = rows.filter(pl.col("FLO_DISPLAY_NAME") == "BP")
    assert bp.height == 20, "two parts at two times for five patients; the -1/-1 placeholder is dropped"
    assert bp.filter(pl.col("COMPONENT") == "SYSTOLIC")["NUMERIC_VALUE"].unique().to_list() == [120.0]
    assert bp.filter(pl.col("COMPONENT") == "DIASTOLIC")["NUMERIC_VALUE"].unique().to_list() == [80.0]
    assert bp["UNIT"].unique().to_list() == ["mmHg"]


def test_items_left_out(rows: pl.DataFrame, built):
    _, summary = built
    names = set(rows["FLO_DISPLAY_NAME"].unique())
    assert names == {"SpO2", "BP", "Temp", "O2 Device"}
    assert summary["items"]["by_reason_left_out"] == {
        "outcome": 2,
        "free_text": 1,
        "formula_summary": 1,
        "rare": 1,
    }


def test_text_values(rows: pl.DataFrame, built):
    _, summary = built
    device = rows.filter(pl.col("FLO_DISPLAY_NAME") == "O2 Device")
    assert device.filter(pl.col("VALUE_CODE").is_not_null())["VALUE_CODE"].unique().to_list() == [
        "Nasal cannula"
    ]
    assert device.filter(pl.col("VALUE_CODE").is_not_null())["UNIT"].null_count() == 10
    # A date and a short text that starts like a number stay as text; the rare free text is dropped.
    assert sorted(device["TEXT_VALUE"].drop_nulls()) == ["03/14/21", "2 L"]
    assert summary["counts"]["text_values_dropped_as_free_text"] == 1
    assert summary["counts"]["rows_without_value"] == 1


def test_implied_units(rows: pl.DataFrame):
    assert rows.filter(pl.col("FLO_DISPLAY_NAME") == "Temp")["UNIT"].unique().to_list() == ["°F"]


def test_counts(built):
    _, summary = built
    counts = summary["counts"]
    assert counts["rows_with_unparsed_time"] == 1
    assert counts["blood_pressure_parts_negative"] == 2
    assert counts["unparsed_rows"] == 0
    assert counts["rows"] == sum(len(r) for r in _parts().values())


def test_unpacked_folder_gives_the_same_rows(archive: Path, rows: pl.DataFrame, tmp_path: Path):
    folder = tmp_path / "Epic_flowsheets_cleaned" / fs.FOLDER_NAME
    with tarfile.open(archive) as tar:
        tar.extractall(tmp_path / "Epic_flowsheets_cleaned", filter="data")
    assert fs.find_source(None, [tmp_path]) == folder
    out = tmp_path / "out"
    fs.build(folder, out, OPTIONS)
    again = pl.read_parquet(sorted((out / fs.TABLE).glob("*.parquet")))
    key = list(again.columns)
    assert again.sort(key, nulls_last=True).equals(rows.sort(key, nulls_last=True))


def test_rebuild_is_reused_unless_options_change(archive: Path, tmp_path: Path, caplog):
    out = tmp_path / "out"
    fs.build(archive, out, OPTIONS)
    first = (out / fs.TABLE / "part-0000.parquet").stat().st_mtime_ns
    fs.build(archive, out, OPTIONS)
    assert (out / fs.TABLE / "part-0000.parquet").stat().st_mtime_ns == first
    summary = fs.build(archive, out, fs.Options(min_surgeries=1, min_value_patients=3, n_buckets=4))
    assert summary["items"]["by_reason_left_out"].get("rare") is None


def test_an_interrupted_build_resumes(archive: Path, rows: pl.DataFrame, tmp_path: Path, monkeypatch):
    """A failure after the first file keeps its buckets; the next build reads only the second file."""
    real = fs.iter_members

    def first_then_fail(source):
        members = real(source)
        yield next(members)
        raise RuntimeError("interrupted")

    out = tmp_path / "out"
    monkeypatch.setattr(fs, "iter_members", first_then_fail)
    with pytest.raises(RuntimeError, match="interrupted"):
        fs.build(archive, out, OPTIONS)
    assert [p.stem for p in (out / "_work" / "members").glob("*.json")] == ["flowsheet_part1.csv"]
    monkeypatch.setattr(fs, "iter_members", real)
    fs.build(archive, out, OPTIONS)
    again = pl.read_parquet(sorted((out / fs.TABLE).glob("*.parquet")))
    key = list(again.columns)
    assert again.sort(key, nulls_last=True).equals(rows.sort(key, nulls_last=True))


def test_missing_column_names_no_value(tmp_path: Path):
    folder = tmp_path / fs.FOLDER_NAME
    folder.mkdir()
    (folder / "flowsheet_part1.csv").write_text(",LOG_ID,MRN,FLO_NAME\n0,secret-id,secret-mrn,x\n")
    with pytest.raises(fs.FlowsheetReadError) as err:
        fs.build(folder, tmp_path / "out", OPTIONS)
    assert "secret" not in str(err.value)
    assert "MEAS_VALUE" in str(err.value)


def test_command_line(archive: Path, tmp_path: Path):
    """`python -m MOVER_MEDS.flowsheets` builds the same shards outside a MEDS-Extract run."""
    out = tmp_path / "cli"
    flags = ["--min-surgeries", "2", "--min-value-patients", "3", "--n-buckets", "4", "--flush-rows", "3"]
    subprocess.run(
        [sys.executable, "-m", "MOVER_MEDS.flowsheets", str(archive), str(out), *flags], check=True
    )
    summary = json.loads((out / fs.SUMMARY_FILE).read_text())
    assert summary["items"]["by_reason_left_out"]["rare"] == 1
    assert len(list((out / fs.TABLE).glob("*.parquet"))) == 4


def test_find_source_reports_where_it_looked(tmp_path: Path):
    with pytest.raises(FileNotFoundError, match="MOVER_FLOWSHEETS") as error:
        fs.find_source(None, [tmp_path / "EMR", tmp_path])
    # It names the paths it expected, and the spec that needs no flowsheets.
    assert str(tmp_path / fs.ARCHIVE_NAME) in str(error.value)
    assert str(tmp_path / "EMR" / fs.ARCHIVE_NAME) in str(error.value)
    assert "spec=MOVER_EMR_only" in str(error.value)
