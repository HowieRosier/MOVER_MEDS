"""The `mover_sis_side_tables` pre-stage of `MOVER_SIS`: the side tables it writes, and what it refuses.

The functions are tested by the examples in their docstrings (run here too) and, through
`write_side_tables`, on the synthetic SIS release of `sis_synthetic.py`. That the stage runs inside
`meds-extract-run spec=MOVER_SIS` is covered by `e2e_sis_synthetic_test.py`.
"""

import doctest
import hashlib
import logging
import shutil
from pathlib import Path

import polars as pl
import pytest
from sis_synthetic import N_SUBJECTS, ORPHAN, P0_SCI, P0_SCI6, TABLES, P, write_sis_input

from MOVER_MEDS import sis_pre_MEDS
from MOVER_MEDS.sis_pre_MEDS import repair_ids, write_side_tables


@pytest.fixture(scope="module")
def sis_raw(tmp_path_factory) -> Path:
    return write_sis_input(tmp_path_factory.mktemp("raw_sis") / "EMR")


def _digests(folder: Path) -> dict[str, str]:
    return {fp.name: hashlib.sha256(fp.read_bytes()).hexdigest() for fp in sorted(folder.iterdir())}


def test_docstring_examples():
    result = doctest.testmod(sis_pre_MEDS)
    assert result.attempted > 0 and result.failed == 0


def test_the_stage_writes_only_the_side_tables_and_leaves_the_release_alone(sis_raw: Path, tmp_path: Path):
    before = _digests(sis_raw)
    written = write_side_tables(sis_raw, tmp_path / "stage")
    assert sorted(fp.name for fp in written) == [
        "drug_names.parquet",
        "io_types.parquet",
        "procedures.parquet",
        "subjects.parquet",
    ]
    assert sorted(fp.name for fp in (tmp_path / "stage").iterdir()) == sorted(fp.name for fp in written)
    assert _digests(sis_raw) == before
    # A rerun writes the same files.
    first = _digests(tmp_path / "stage")
    write_side_tables(sis_raw, tmp_path / "stage")
    assert _digests(tmp_path / "stage") == first


def test_every_spelling_of_a_surgery_gets_its_subject_id(sis_raw: Path, tmp_path: Path):
    write_side_tables(sis_raw, tmp_path)
    subjects = dict(pl.read_parquet(tmp_path / "subjects.parquet").iter_rows())
    # The surgeries are ranked by their intact id; P[0] is spelled three ways.
    assert {pid: subjects[pid] for pid in P} == {pid: i for i, pid in enumerate(P, start=1)}
    assert subjects[P0_SCI] == subjects[P0_SCI6] == 1
    assert len(subjects) == N_SUBJECTS + 2 and ORPHAN not in subjects


def test_the_other_side_tables(sis_raw: Path, tmp_path: Path):
    write_side_tables(sis_raw, tmp_path)
    drugs = dict(pl.read_parquet(tmp_path / "drug_names.parquet").iter_rows())
    assert drugs["Propofol  drip"] == "Propofol drip" and drugs["Fentanyl"] == "Fentanyl"
    procedures = dict(pl.read_parquet(tmp_path / "procedures.parquet").iter_rows())
    # Keyed on the id as patient_information spells it; P[2] has no procedure.
    assert procedures[P0_SCI] == "CABG X3 ON PUMP" and P[2] not in procedures
    assert dict(pl.read_parquet(tmp_path / "io_types.parquet").iter_rows()) == {
        "Cell saver blood": None,
        "Ebl": "OUTPUT",
        "Plasmalyte": "INPUT",
        "Urine": "OUTPUT",
    }


def test_the_log_gives_counts_without_small_cells(sis_raw: Path, tmp_path: Path, caplog):
    with caplog.at_level(logging.INFO, logger=sis_pre_MEDS.__name__):
        write_side_tables(sis_raw, tmp_path)
    text = caplog.text
    assert "Ids of patient_information a spreadsheet wrote in scientific notation" in text
    assert "Rows of patient_vitals" in text and "fewer than 20" in text
    # No id is ever logged.
    assert not any(pid in text for pid in [*P, P0_SCI, P0_SCI6, ORPHAN])


def _copy_with(sis_raw: Path, tmp_path: Path, table: str, frame: pl.DataFrame) -> Path:
    raw = tmp_path / "EMR"
    shutil.copytree(sis_raw, raw)
    frame.write_csv(raw / f"{table}.csv")
    return raw


@pytest.mark.parametrize(
    ("table", "change", "message"),
    [
        (
            "patient_vitals",
            pl.col("Obs_time").str.replace(r"^2016-03-04 08:01:00$", "03/04/2016 08:01"),
            "Times of patient_vitals in another layout",
        ),
        (
            "patient_labs",
            pl.col("Na").str.replace("^139$", "139 (H)"),
            "Values of patient_labs that are no number",
        ),
        ("patient_information", pl.col("PID").str.replace(f"^{P[2]}$", P[3]), "PIDs on more than one row"),
    ],
)
def test_the_stage_refuses_a_release_the_spec_would_misread(sis_raw, tmp_path, table, change, message):
    raw = _copy_with(sis_raw, tmp_path, table, TABLES[table].with_columns(change))
    with pytest.raises(ValueError, match=message):
        write_side_tables(raw, tmp_path / "stage")


def test_a_missing_table_is_named(sis_raw: Path, tmp_path: Path):
    raw = tmp_path / "EMR"
    shutil.copytree(sis_raw, raw)
    (raw / "patient_a_line.csv").unlink()
    with pytest.raises(FileNotFoundError, match="patient_a_line"):
        write_side_tables(raw, tmp_path / "stage")


def test_an_id_that_two_intact_ids_could_be_is_not_repaired():
    a, b = "1234567890123456", "1234999999999999"
    repaired, counts = repair_ids(["1.23E+15", "a" * 16], [a, b, "a" * 16])
    assert repaired == {} and counts["ambiguous"] == 1
    # Nor an intact id that is a surgery of its own, nor one two spellings claim.
    repaired, counts = repair_ids(["1.23E+15", a], [a])
    assert repaired == {} and counts["without_a_match"] == 1
    repaired, counts = repair_ids(["1.23E+15", "1.23457E+15"], [a])
    assert repaired == {} and counts["ambiguous"] == 2
