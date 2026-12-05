"""The opt-in spec `MOVER_with_billing`: the default spec plus `patient_coding` and `patient_history`.

`MOVER_with_billing` is a copy of the default spec, written by `scripts/write_with_billing_spec.py`, with
its own blocks for the two tables after it. These tests check that the copy is up to date and changes
nothing but the dataset name and the pre-stage option, then run `meds-extract-run spec=MOVER_with_billing`
over the synthetic release of `conftest.py` (without the suMEDS enrichment) and check that the two tables'
events sit at the end of each patient's hospital record, never without a time, under their own prefixes;
that a CPT code gets no description and no revenue-centre name; and that every other event and code is
exactly what the default spec builds from the same input.
"""

import importlib.util
import shutil
from datetime import datetime
from pathlib import Path

import polars as pl
import pytest
import yaml
from conftest import ORPHAN, P
from MEDS_extract.config import MessyConfig
from sumeds.testing import dataset_metadata, read_codes, run_cli

from MOVER_MEDS.pre_MEDS import BILLING_NAME_TABLES, BILLING_TABLES, STAGE_NAME, write_side_tables

SPEC, DEFAULT_SPEC = "MOVER_with_billing", "MOVER"
ROOT = Path(__file__).parents[1]
PACKAGE_DIR = ROOT / "src" / "MOVER_MEDS"
NOT_TABLES = {"etl", "sources", "_defaults"}
#: The code prefixes of the two tables, and the events that are not theirs.
NEW_PREFIXES = ("BILLING//", "DIAGNOSIS_HISTORY//")
NEW = pl.col("code").str.starts_with(NEW_PREFIXES[0]) | pl.col("code").str.starts_with(NEW_PREFIXES[1])
#: The end of the hospital record, the last discharge, of the subjects with events of the two tables.
RECORD_END = {
    1: datetime(2020, 1, 9, 12, 30),
    2: datetime(2021, 3, 9, 20, 0),  # the second of two stays
    4: datetime(2019, 12, 1, 23, 59, 59),  # a same-day stay: the end of its surgery's date
    9: datetime(2022, 9, 5, 15, 0),
}


def _writer():
    spec = importlib.util.spec_from_file_location(
        "write_with_billing_spec", ROOT / "scripts" / "write_with_billing_spec.py"
    )
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def _raw(name: str) -> dict:
    return yaml.safe_load((PACKAGE_DIR / name).read_text())


def test_the_copy_of_the_default_spec_is_up_to_date():
    """Run `uv run python scripts/write_with_billing_spec.py` after changing event_configs.yaml."""
    writer = _writer()
    current = writer.WITH_BILLING_SPEC.read_text()
    assert writer.render(writer.BASE_SPEC.read_text(), current) == current


def test_the_spec_is_the_default_spec_plus_the_two_tables():
    default, opt_in = _raw("event_configs.yaml"), _raw("event_configs_with_billing.yaml")
    assert set(opt_in) - set(default) == set(BILLING_TABLES)
    assert {table: opt_in[table] for table in default if table != "etl"} == {
        table: body for table, body in default.items() if table != "etl"
    }
    assert opt_in["etl"] == {
        **default["etl"],
        "dataset_name": SPEC,
        "pre_stages": [{STAGE_NAME: {"with_billing": True}}],
    }
    config = MessyConfig.load(SPEC)
    assert config.dataset_name == SPEC
    assert set(config.table_prefixes) == set(MessyConfig.load(DEFAULT_SPEC).table_prefixes) | set(
        BILLING_TABLES
    )


def _own_blocks() -> dict:
    opt_in = _raw("event_configs_with_billing.yaml")
    return {table: opt_in[table] for table in BILLING_TABLES}


def test_the_two_tables_join_the_subjects_and_their_names():
    for table, column in BILLING_TABLES.items():
        joins = _own_blocks()[table]["_table"]["joins"]
        subjects = joins["subjects"]
        assert (
            subjects.get("left_on", subjects.get("key")),
            subjects.get("right_on", subjects.get("key")),
        ) == (
            column,
            "MRN",
        )
        assert subjects["cols"] == ["subject_id", "record_end"]
    assert {t for blocks in _own_blocks().values() for t in blocks["_table"]["joins"]} == {
        "subjects",
        *BILLING_NAME_TABLES,
    }


def test_every_event_of_the_two_tables_sits_at_the_record_end_and_is_described():
    """No static event (`time: null`), no raw time, no other time; every block describes its codes."""
    blocks = {
        f"{table}/{name}": block
        for table, body in _own_blocks().items()
        for name, block in body.items()
        if not name.startswith("_")
    }
    assert blocks
    for name, block in blocks.items():
        assert block["time"] == "$record_end", name
        assert block["_metadata"]["_self"]["description"], name
        assert block["code"].startswith(('f"BILLING//', 'f"DIAGNOSIS_HISTORY//')), name


@pytest.fixture(scope="session")
def default_output(tmp_path_factory, raw_dir: Path) -> Path:
    output_dir = tmp_path_factory.mktemp("default") / "MEDS_cohort"
    run_cli(*_run(DEFAULT_SPEC, raw_dir, output_dir))
    return output_dir


@pytest.fixture(scope="session")
def opt_in_output(tmp_path_factory, raw_dir: Path) -> Path:
    output_dir = tmp_path_factory.mktemp("with_billing") / "MEDS_cohort"
    run_cli(*_run(SPEC, raw_dir, output_dir))
    return output_dir


def _run(spec: str, raw_dir: Path, output_dir: Path) -> list[str]:
    return [
        "meds-extract-run",
        f"spec={spec}",
        f"output_dir={output_dir}",
        "do_download=false",
        f"input_dir={raw_dir}",
        "skip_stages=[sumeds_enrich]",
    ]


def _events(output_dir: Path) -> pl.DataFrame:
    shards = sorted((output_dir / "data").rglob("*.parquet"))
    return pl.concat([pl.read_parquet(fp) for fp in shards], how="diagonal_relaxed")


def test_the_events_of_the_two_tables(opt_in_output: Path):
    events = _events(opt_in_output)
    new = events.filter(NEW).sort("subject_id", "code")
    assert new.select("subject_id", "code").rows() == [
        # The CPT code of two sources and the code written three times are one event each.
        (1, "BILLING//CPT_HCPCS//99999"),
        (1, "BILLING//CPT_HCPCS//J9999"),
        (1, "BILLING//ICD10CM//D62"),
        (1, "BILLING//ICD10PCS//5A1955Z"),
        (1, "DIAGNOSIS_HISTORY//ICD//9CM//428.0"),
        (1, "DIAGNOSIS_HISTORY//ICD//9CM//IMO0001"),
        (1, "DIAGNOSIS_HISTORY//NAME//COVID-19"),
        (2, "BILLING//ICD10CM//W19.XXXA"),
        (4, "DIAGNOSIS_HISTORY//ICD//9CM//401.9"),
        (9, "DIAGNOSIS_HISTORY//ICD//9CM//428.0"),
    ]  # not: the patient without a record end (subject 7), the row without a code, ORPHAN
    # Each at the end of the subject's hospital record: the subject's last HOSPITAL_DISCHARGE event, or for
    # subject 4 the end of the date of a surgery on the day of the discharge.
    assert {(s, t) for s, t in new.select("subject_id", "time").rows()} == set(RECORD_END.items())
    discharges = events.filter(pl.col("code").str.starts_with("HOSPITAL_DISCHARGE//"))
    last = dict(discharges.group_by("subject_id").agg(pl.col("time").max()).rows())
    assert all(last[s] == t for s, t in RECORD_END.items() if s != 4)
    assert last[4] < RECORD_END[4]
    # No value, no surgery, never visit diagnoses' codes.
    assert new["text_value"].null_count() == new["numeric_value"].null_count() == new.height
    assert new["operation_id"].null_count() == new.height
    history = pl.col("source_block").str.starts_with("patient_history")
    assert events.filter(pl.col("code").str.starts_with("DIAGNOSIS//") & history).is_empty()


def test_no_event_of_the_two_tables_is_static_or_after_the_record_end(opt_in_output: Path):
    events = _events(opt_in_output)
    new = events.filter(NEW)
    assert new["time"].null_count() == 0
    assert set(new["source_block"]) == {
        "patient_coding/billing_code",
        "patient_history/diagnosis_history_icd9",
        "patient_history/diagnosis_history_name",
    }
    assert new.filter(
        pl.col("time") > pl.col("subject_id").replace_strict(RECORD_END, default=None)
    ).is_empty()


def test_code_metadata_of_the_two_tables(opt_in_output: Path):
    rows = read_codes(opt_in_output)
    assert rows["BILLING//ICD10CM//D62"]["description"].startswith(
        "Billing code, ICD-10-CM diagnosis: Acute posthemorrhagic anemia (MOVER"
    )  # the name, not #NAME?
    assert rows["BILLING//ICD10PCS//5A1955Z"]["description"].startswith(
        "Billing code, ICD-10-PCS procedure: Respiratory Ventilation, Greater than 96 Consecutive Hours"
    )
    assert rows["DIAGNOSIS_HISTORY//ICD//9CM//428.0"]["description"].startswith(
        "Diagnosis in the patient's record: Heart failure (MOVER"
    )  # its most frequent name
    assert rows["DIAGNOSIS_HISTORY//NAME//COVID-19"]["description"].startswith(
        "Diagnosis in the patient's record without a code: COVID-19"
    )
    # A CPT or HCPCS code is described by its number only: no revenue centre, no #NAME?, no CPT descriptor.
    for code in ("BILLING//CPT_HCPCS//99999", "BILLING//CPT_HCPCS//J9999"):
        description = rows[code]["description"]
        assert description.startswith(f"Billing code {code.rsplit('//', 1)[1]}, CPT-4 or HCPCS Level II")
        assert "REVENUE" not in description and "#NAME?" not in description
        assert rows[code]["parent_codes"] is None
    # Vocabulary references for the ICD codes, where the code has the vocabulary's shape.
    assert rows["BILLING//ICD10CM//D62"]["parent_codes"] == ["ICD10CM//D62"]
    assert rows["BILLING//ICD10PCS//5A1955Z"]["parent_codes"] == ["ICD10PCS//5A1955Z"]
    assert rows["DIAGNOSIS_HISTORY//ICD//9CM//428.0"]["parent_codes"] == ["ICD9CM//428.0"]
    assert rows["DIAGNOSIS_HISTORY//ICD//9CM//IMO0001"]["parent_codes"] is None
    assert not [
        code for code, row in rows.items() if "REVENUE" in code or "REVENUE" in (row["description"] or "")
    ]


def test_everything_else_is_the_default_build(default_output: Path, opt_in_output: Path):
    """The opt-in spec adds events and codes; it changes none of the default spec's."""
    assert dataset_metadata(opt_in_output)["dataset_name"] == SPEC
    assert dataset_metadata(default_output)["dataset_name"] == DEFAULT_SPEC
    order = ["subject_id", "time", "code", "source_block", "numeric_value", "text_value", "operation_id"]
    default = _events(default_output).sort(order, nulls_last=True)
    opt_in = _events(opt_in_output).filter(~NEW).sort(order, nulls_last=True)
    assert opt_in.select(default.columns).equals(default)
    assert _events(default_output).filter(NEW).is_empty()
    default_codes, opt_in_codes = read_codes(default_output), read_codes(opt_in_output)
    assert {code: opt_in_codes[code] for code in default_codes} == default_codes
    assert all(code.startswith(NEW_PREFIXES) for code in set(opt_in_codes) - set(default_codes))
    # The same subjects in the same splits.
    splits = [
        pl.read_parquet(d / "metadata" / "subject_splits.parquet").sort("subject_id")
        for d in (default_output, opt_in_output)
    ]
    assert splits[0].equals(splits[1])


def test_the_pre_stage_reads_the_two_tables_only_when_asked(raw_dir: Path, tmp_path: Path):
    release = tmp_path / "release"
    shutil.copytree(raw_dir, release)
    for table in BILLING_TABLES:
        (release / f"{table}.csv").unlink()
    # The default spec's pre-stage does not need them.
    written = write_side_tables(release, tmp_path / "default")
    assert sorted(fp.name for fp in written) == [
        "lab_names.parquet",
        "medication_names.parquet",
        "subjects.parquet",
        "surgeries.parquet",
    ]
    with pytest.raises(FileNotFoundError, match=r"No patient_coding\.csv"):
        write_side_tables(release, tmp_path / "opt_in", with_billing=True)


def test_the_side_tables_of_the_two_tables(raw_dir: Path, tmp_path: Path):
    written = write_side_tables(raw_dir, tmp_path / "stage", with_billing=True)
    assert sorted(fp.name for fp in written) == [
        "billing_code_names.parquet",
        "history_names.parquet",
        "lab_names.parquet",
        "medication_names.parquet",
        "subjects.parquet",
        "surgeries.parquet",
    ]
    billing = pl.read_parquet(tmp_path / "stage" / "billing_code_names.parquet")
    # ICD-10 codes only, never `#NAME?`; the CPT and HCPCS codes have no description.
    assert billing.rows() == [
        ("ICD-10-CM", "D62", "Acute posthemorrhagic anemia"),
        ("ICD-10-CM", "K35.80", "Acute appendicitis"),
        ("ICD-10-CM", "W19.XXXA", "Unspecified fall, initial encounter"),
        ("ICD-10-PCS", "5A1955Z", "Respiratory Ventilation, Greater than 96 Consecutive Hours"),
    ]
    history = pl.read_parquet(tmp_path / "stage" / "history_names.parquet")
    assert history.rows() == [
        ("250.00", "Diabetes"),
        ("401.9", "Hypertension"),
        ("428.0", "Heart failure"),
        ("IMO0001", "Reserved"),
    ]
    subjects = pl.read_parquet(tmp_path / "stage" / "subjects.parquet")
    assert subjects.height == len(P)  # no spelling of their own in the synthetic release
    ends = dict(subjects.select("MRN", "record_end").rows())
    assert ends[P[0]] == RECORD_END[1] and ends[P[1]] == RECORD_END[2] and ends[P[3]] == RECORD_END[4]
    assert ends[P[6]] is None  # an admission without a discharge time
    assert ORPHAN not in ends


def test_the_rows_without_a_record_end_are_counted(raw_dir: Path, tmp_path: Path, caplog):
    with caplog.at_level("INFO", logger="MOVER_MEDS.pre_MEDS"):
        write_side_tables(raw_dir, tmp_path / "stage", with_billing=True)
    lines = [r.getMessage() for r in caplog.records]
    for table in BILLING_TABLES:
        assert (
            f"Rows of {table} whose patient has no record end (no usable last discharge; not converted): "
            "{'rows_without_record_end': 'fewer than 20', 'patients_without_record_end': 'fewer than 20'}"
        ) in lines


def test_a_spelling_in_scientific_notation_of_the_two_tables_is_repaired(raw_dir: Path, tmp_path: Path):
    """A spreadsheet wrote some MRNs of `patient_coding` in scientific notation (#4): with the option, such a
    spelling joins `subjects` under its patient; without it, only the default tables' spellings do."""
    release = tmp_path / "release"
    shutil.copytree(raw_dir, release)
    patient, spelled = "1234567890123456", "1.23E+15"  # made up; an MRN that looks like a number
    info = pl.read_csv(release / "patient_information.csv", infer_schema=False)
    row = info.filter(pl.col("LOG_ID") == "L12").with_columns(
        pl.lit(patient).alias("MRN"), pl.lit("L99999").alias("LOG_ID")
    )
    pl.concat([info, row]).write_csv(release / "patient_information.csv")
    coding = pl.read_csv(release / "patient_coding.csv", infer_schema=False)
    pl.concat([coding, coding.head(1).with_columns(pl.lit(spelled).alias("MRN"))]).write_csv(
        release / "patient_coding.csv"
    )
    write_side_tables(release, tmp_path / "opt_in", with_billing=True)
    subjects = pl.read_parquet(tmp_path / "opt_in" / "subjects.parquet")
    by_spelling = {r["MRN"]: r for r in subjects.to_dicts()}
    assert by_spelling[spelled]["repaired_MRN"] == patient
    assert by_spelling[spelled]["subject_id"] == by_spelling[patient]["subject_id"]
    assert by_spelling[spelled]["record_end"] == by_spelling[patient]["record_end"] is not None
    write_side_tables(release, tmp_path / "default")
    assert spelled not in pl.read_parquet(tmp_path / "default" / "subjects.parquet")["MRN"].to_list()
