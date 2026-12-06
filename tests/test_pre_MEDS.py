"""The `mover_side_tables` pre-stage: the side tables it writes, and what it refuses.

The functions are tested by the examples in their docstrings (run here too) and, through
`write_side_tables`, on the synthetic release of `conftest.py`. That the stage runs inside
`meds-extract-run spec=MOVER`, before `convert_to_parquet`, is covered by `e2e_synthetic_test.py`, whose
events all depend on the `subjects` side table.
"""

import doctest
import hashlib
import shutil
from datetime import datetime
from pathlib import Path

import polars as pl
import pytest
from conftest import ORPHAN, P

from MOVER_MEDS import ids, pre_MEDS
from MOVER_MEDS.pre_MEDS import write_side_tables


def _digests(folder: Path) -> dict[str, str]:
    return {fp.name: hashlib.sha256(fp.read_bytes()).hexdigest() for fp in sorted(folder.iterdir())}


@pytest.mark.parametrize("module", [pre_MEDS, ids])
def test_docstring_examples(module):
    result = doctest.testmod(module)
    assert result.attempted > 0 and result.failed == 0


def test_the_stage_writes_only_the_side_tables_and_leaves_the_release_alone(raw_dir: Path, tmp_path: Path):
    before = _digests(raw_dir)
    written = write_side_tables(raw_dir, tmp_path / "stage")
    assert sorted(fp.name for fp in written) == [
        "lab_names.parquet",
        "medication_names.parquet",
        "subjects.parquet",
        "surgeries.parquet",
    ]
    assert sorted(fp.name for fp in (tmp_path / "stage").iterdir()) == sorted(fp.name for fp in written)
    assert _digests(raw_dir) == before


def test_subjects_are_numbered_by_mrn_and_carry_the_first_admission(raw_dir: Path, tmp_path: Path):
    write_side_tables(raw_dir, tmp_path / "stage")
    subjects = pl.read_parquet(tmp_path / "stage" / "subjects.parquet").sort("subject_id")
    # The patients of patient_information; ORPHAN, whose id sorts first, is in other tables only.
    assert subjects["MRN"].to_list() == P and subjects["subject_id"].to_list() == list(range(1, len(P) + 1))
    assert subjects["repaired_MRN"].to_list() == P  # no id of the synthetic release needs repair
    assert ORPHAN not in subjects["MRN"].to_list()
    first = dict(
        zip(
            subjects["MRN"],
            zip(subjects["first_admission"], subjects["age_at_first_admission"], strict=True),
            strict=True,
        )
    )
    assert first[P[0]] == (datetime(2020, 1, 2, 8, 5), 70.0)
    assert first[P[1]] == (datetime(2021, 3, 4, 10, 0), 90.0)  # the first stay, not the later one (age 91)
    assert first[P[3]] == (None, None)  # no age on any row
    assert first[P[6]] == (
        datetime(2022, 8, 1, 7, 0),
        33.0,
    )  # an admission without a discharge still dates the birth


def test_one_name_per_code(raw_dir: Path, tmp_path: Path):
    write_side_tables(raw_dir, tmp_path / "stage")
    labs = pl.read_parquet(tmp_path / "stage" / "lab_names.parquet")
    # 2160-0 is "Creatinine" on three rows and "Creatinine [Mass/volume]" on one.
    assert dict(labs.rows()) == {"2160-0": "Creatinine", "2345-7": "Glucose", "718-7": "Hemoglobin"}
    meds = pl.read_parquet(tmp_path / "stage" / "medication_names.parquet")
    # 100 has a row without a name; 200 has two names once each and takes the first in sorted order.
    assert dict(meds.rows()) == {"100": "CEFAZOLIN 2 G", "200": "PROPOFOL"}
    assert meds.schema["MEDICATION_ID"] == pl.String  # the spec joins on the id as text


def test_a_rerun_gives_the_same_tables(raw_dir: Path, tmp_path: Path):
    write_side_tables(raw_dir, tmp_path / "stage")
    first = _digests(tmp_path / "stage")
    write_side_tables(raw_dir, tmp_path / "stage")
    assert _digests(tmp_path / "stage") == first


def test_a_missing_table_stops_the_run(raw_dir: Path, tmp_path: Path):
    release = tmp_path / "release"
    shutil.copytree(raw_dir, release)
    (release / "patient_labs.csv").unlink()
    with pytest.raises(FileNotFoundError, match=r"No patient_labs\.csv"):
        write_side_tables(release, tmp_path / "stage")


def _release_with(raw_dir: Path, tmp_path: Path, table: str, column: str, where: pl.Expr, value: str) -> Path:
    """A copy of the synthetic release: `column` of the rows of `table` matching `where` is `value`."""
    release = tmp_path / "release"
    shutil.copytree(raw_dir, release)
    rows = pl.read_csv(release / f"{table}.csv", infer_schema=False)
    changed = rows.with_columns(pl.when(where).then(pl.lit(value)).otherwise(pl.col(column)).alias(column))
    assert not changed.equals(rows)
    changed.write_csv(release / f"{table}.csv")
    return release


def test_stays_that_break_the_spec_s_assumptions_stop_the_run(raw_dir: Path, tmp_path: Path):
    # The second surgery of the first stay now names another discharge time: one stay, two discharges.
    release = _release_with(
        raw_dir,
        tmp_path,
        "patient_information",
        "HOSP_DISCH_TIME",
        pl.col("LOG_ID") == "L02",
        "1/10/20 12:30",
    )
    with pytest.raises(ValueError, match="break an assumption of the MOVER config"):
        write_side_tables(release, tmp_path / "stage")
    assert not (tmp_path / "stage").exists()  # nothing is written before the check


def test_a_surgery_that_names_two_stays_stops_the_run(raw_dir: Path, tmp_path: Path):
    # One of the two identical rows of surgery L01 now names a stay of its own (consistent in itself,
    # after the patient's other stay): the surgery has two admission and two discharge times.
    release = tmp_path / "release"
    shutil.copytree(raw_dir, release)
    info = pl.read_csv(release / "patient_information.csv", infer_schema=False).with_row_index("row")
    second = pl.col("row") == info.filter(pl.col("LOG_ID") == "L01")["row"].max()
    info.with_columns(
        pl.when(second)
        .then(pl.lit("2/1/20 8:00"))
        .otherwise(pl.col("HOSP_ADMSN_TIME"))
        .alias("HOSP_ADMSN_TIME"),
        pl.when(second)
        .then(pl.lit("2/3/20 8:00"))
        .otherwise(pl.col("HOSP_DISCH_TIME"))
        .alias("HOSP_DISCH_TIME"),
    ).drop("row").write_csv(release / "patient_information.csv")
    assert pre_MEDS.check_stays(pre_MEDS._scan(release, "patient_information"))["disagree_on_discharge"] == 0
    with pytest.raises(ValueError, match="more than one admission or discharge time"):
        write_side_tables(release, tmp_path / "stage")
    assert not (tmp_path / "stage").exists()


@pytest.mark.parametrize(
    ("table", "column", "where", "value"),
    [
        ("patient_information", "DISCH_DISP", pl.col("DISCH_DISP") == "Expired", "Expired "),
        ("patient_post_op_complications", "Element_abbr", pl.col("Element_abbr") == "Other", " Other"),
    ],
)
def test_blanks_around_a_value_the_spec_compares_as_recorded_stop_the_run(
    raw_dir: Path, tmp_path: Path, table: str, column: str, where: pl.Expr, value: str
):
    release = _release_with(raw_dir, tmp_path, table, column, where, value)
    with pytest.raises(ValueError, match=rf"values of {table}\.{column} have blanks around them"):
        write_side_tables(release, tmp_path / "stage")
    assert not (tmp_path / "stage").exists()


@pytest.mark.parametrize(
    ("table", "column", "where", "value"),
    [
        ("patient_information", "MRN", pl.col("MRN") == P[8], f" {P[8]}"),
        ("patient_labs", "MRN", pl.col("MRN") == P[7], f"{P[7]} "),
        ("patient_visit", "LOG_ID", pl.col("LOG_ID") == "L10", " L10"),
    ],
)
def test_blanks_around_an_id_the_spec_joins_as_recorded_stop_the_run(
    raw_dir: Path, tmp_path: Path, table: str, column: str, where: pl.Expr, value: str
):
    # The side tables hold the ids stripped and the spec joins them as recorded: without the check, the
    # rows of a padded id would find no subject or no stay and be left out without a log line.
    release = _release_with(raw_dir, tmp_path, table, column, where, value)
    with pytest.raises(ValueError, match=rf"values of {table}\.{column} have blanks around them"):
        write_side_tables(release, tmp_path / "stage")
    assert not (tmp_path / "stage").exists()


def test_the_rows_of_patients_outside_the_cohort_are_counted(raw_dir: Path, tmp_path: Path, caplog):
    with caplog.at_level("INFO", logger="MOVER_MEDS.pre_MEDS"):
        write_side_tables(raw_dir, tmp_path / "stage")
    lines = [r.getMessage() for r in caplog.records]
    # ORPHAN has one lab row and one visit row; small counts are not logged as numbers.
    prefix = (
        "by patient (a row whose patient is not in patient_information is not converted; an MRN in "
        "scientific notation is repaired first): "
    )
    few = "fewer than 20"
    assert (
        f"Rows of patient_labs {prefix}{{'rows': '{few}', 'rows_with_a_repaired_mrn': 0, 'rows_outside': "
        f"'{few}', 'patients_outside': '{few}', 'rows_outside_in_scientific_notation': 0}}" in lines
    )
    assert (
        f"Rows of patient_lda {prefix}{{'rows': '{few}', 'rows_with_a_repaired_mrn': 0, 'rows_outside': 0, "
        "'patients_outside': 0, 'rows_outside_in_scientific_notation': 0}" in lines
    )
    assert (
        "MRNs a spreadsheet wrote in scientific notation (distinct spellings in the tables the config reads; "
        "one that is not repaired stays as it is): {'in_scientific_notation': 0, 'repaired_by_value': 0, "
        "'repaired_through_the_other_id': 0, 'ambiguous': 0, 'without_a_match': 0, "
        "'standing_for_several_ids': 0}" in lines
    )
    assert any(
        line.startswith("Surgeries of patient_information: {'surgeries': 'fewer than 20'") for line in lines
    )
