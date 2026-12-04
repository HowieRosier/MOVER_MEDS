"""The opt-in flowsheet measurements, end to end, on the synthetic release of `conftest.py`.

The opt-in spec runs the `mover_flowsheets` pre-stage and converts its `flowsheets` table. This runs a copy
of it with thresholds that suit a handful of made-up patients (the stage options are part of the spec), over
the synthetic EMR tables and a synthetic flowsheet archive found through `MOVER_FLOWSHEETS`, without the
suMEDS enrichment, and checks the measurement events and their code metadata, and that every other event
is exactly what the default spec builds from the same EMR tables.
"""

import doctest
import importlib.util
import io
import os
import tarfile
from datetime import datetime
from pathlib import Path

import polars as pl
import pytest
import yaml
from conftest import ORPHAN, P
from MEDS_extract.config import MessyConfig
from sumeds.testing import read_codes, run_cli

from MOVER_MEDS import flowsheets as fs

SPEC = "MOVER_with_flowsheets"
SPEC_FP = Path(__file__).parents[1] / "src" / "MOVER_MEDS" / "event_configs_with_flowsheets.yaml"
STAGE_OPTIONS = (
    "    - mover_flowsheets:\n        min_surgeries: 2\n        min_value_patients: 2\n        n_buckets: 3\n"
)
MEASUREMENT = pl.col("code").str.starts_with("MEASUREMENT//")

HEADER = ",LOG_ID,MRN,FLO_NAME,FLO_DISPLAY_NAME,RECORD_TYPE,RECORDED_TIME,MEAS_VALUE,UNITS"
T0, T1 = "2020-01-02 08:00:00", "2020-01-02 09:00:00"


def _patient_rows(log_id: str, mrn: str, t: str) -> list[list[str]]:
    return [
        [log_id, mrn, " Vital Signs", "SpO2 ", "PRE-OP", t, "98", "%"],
        [log_id, mrn, "Vital Signs", "BP", "PRE-OP", t, "120/80", ""],
        [log_id, mrn, "Vital Signs", "Temp", "PRE-OP", t, "98.6", ""],
        [log_id, mrn, "Vital Signs", "O2 Device", "PRE-OP", t, "Nasal cannula", ""],
        [log_id, mrn, "Complication/Disposition", "OR COMPLICATIONS", "POST-OP", t, "None", ""],
    ]


FLOWSHEETS = {
    # P[0] (subject 1): two surgeries of one stay, so its rows are there twice; P[1] (subject 2) once.
    "flowsheet_part1.csv": _patient_rows("L01", P[0], T0) + _patient_rows("L03", P[1], T0),
    "flowsheet_part2.csv": _patient_rows("L02", P[0], T0)
    + _patient_rows("L02", P[0], T1)
    # A patient who is not in patient_information: no subject, no events.
    + _patient_rows("L98", ORPHAN, T0),
}


@pytest.fixture(scope="module")
def flowsheet_archive(tmp_path_factory) -> Path:
    fp = tmp_path_factory.mktemp("flowsheets") / fs.ARCHIVE_NAME
    with tarfile.open(fp, "w:gz") as tar:
        for name, rows in FLOWSHEETS.items():
            data = "\n".join([HEADER] + [",".join([str(i), *r]) for i, r in enumerate(rows)]).encode()
            info = tarfile.TarInfo(f"{fs.FOLDER_NAME}/{name}")
            info.size = len(data)
            tar.addfile(info, io.BytesIO(data))
    return fp


def _run(spec: str, raw_dir: Path, output_dir: Path, archive: Path | None = None) -> pl.DataFrame:
    env = dict(os.environ)
    if archive is not None:
        os.environ["MOVER_FLOWSHEETS"] = str(archive)
    try:
        run_cli(
            "meds-extract-run",
            f"spec={spec}",
            f"output_dir={output_dir}",
            "do_download=false",
            f"input_dir={raw_dir}",
            "skip_stages=[sumeds_enrich]",
        )
    finally:
        os.environ.clear()
        os.environ.update(env)
    shards = sorted((output_dir / "data").rglob("*.parquet"))
    return pl.concat([pl.read_parquet(fp) for fp in shards], how="diagonal_relaxed")


@pytest.fixture(scope="module")
def built(tmp_path_factory, raw_dir: Path, flowsheet_archive: Path) -> tuple[Path, pl.DataFrame]:
    spec = SPEC_FP.read_text()
    assert spec.count("    - mover_flowsheets\n") == 1
    root = tmp_path_factory.mktemp("with_flowsheets")
    spec_fp = root / "spec.yaml"
    spec_fp.write_text(spec.replace("    - mover_flowsheets\n", STAGE_OPTIONS))
    out = root / "MEDS_cohort"
    return out, _run(str(spec_fp), raw_dir, out, flowsheet_archive)


@pytest.fixture(scope="module")
def default_events(tmp_path_factory, raw_dir: Path) -> pl.DataFrame:
    return _run("MOVER", raw_dir, tmp_path_factory.mktemp("default") / "MEDS_cohort")


def _writer():
    fp = Path(__file__).parents[1] / "scripts" / "write_with_flowsheets_spec.py"
    spec = importlib.util.spec_from_file_location("write_with_flowsheets_spec", fp)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def test_the_writer_example():
    result = doctest.testmod(_writer())
    assert result.attempted > 0 and result.failed == 0


def test_the_copy_of_the_default_spec_is_up_to_date():
    """Run `uv run python scripts/write_with_flowsheets_spec.py` after changing event_configs.yaml."""
    writer = _writer()
    current = writer.WITH_FLOWSHEETS_SPEC.read_text()
    assert writer.render(writer.BASE_SPEC.read_text(), current) == current


def test_only_the_name_and_the_pre_stages_differ_from_the_default_spec():
    default = yaml.safe_load(SPEC_FP.with_name("event_configs.yaml").read_text())
    opt_in = yaml.safe_load(SPEC_FP.read_text())
    assert opt_in.pop("flowsheets")
    assert opt_in["etl"].pop("dataset_name") == SPEC
    assert opt_in["etl"].pop("pre_stages") == [*default["etl"].pop("pre_stages"), fs.STAGE_NAME]
    default["etl"].pop("dataset_name")
    assert opt_in == default


def test_the_spec_is_registered_and_reads_the_flowsheets():
    config = MessyConfig.load(SPEC)
    assert config.dataset_name == SPEC
    assert "flowsheets" in config.table_prefixes
    raw = yaml.safe_load(SPEC_FP.read_text())
    assert [s if isinstance(s, str) else next(iter(s)) for s in raw["etl"]["pre_stages"]][-1] == fs.STAGE_NAME
    # The pre-stage writes exactly the columns the spec reads, so convert_to_parquet links its shards.
    assert set(config.needed_source_columns()["flowsheets"]) == set(fs.OUTPUT_SCHEMA.names)


def test_measurement_events(built):
    _, events = built
    got = (
        events.filter(MEASUREMENT)
        .select("subject_id", "time", "code", "numeric_value", "text_value")
        .sort("subject_id", "time", "code")
    )
    t0, t1 = datetime(2020, 1, 2, 8), datetime(2020, 1, 2, 9)
    expected = []
    for subject, times in ((1, [t0, t1]), (2, [t0])):
        for t in times:
            expected += [
                (subject, t, "MEASUREMENT//Vital Signs//BP//DIASTOLIC//UNK", 80.0, None),
                (subject, t, "MEASUREMENT//Vital Signs//BP//SYSTOLIC//UNK", 120.0, None),
                (subject, t, "MEASUREMENT//Vital Signs//O2 Device//Nasal cannula", None, None),
                (subject, t, "MEASUREMENT//Vital Signs//SpO2//%", 98.0, None),
                (subject, t, "MEASUREMENT//Vital Signs//Temp//UNK", 98.6, None),
            ]
    assert got.with_columns(pl.col("numeric_value").cast(pl.Float64).round(3)).rows() == expected
    assert events.filter(MEASUREMENT)["operation_id"].null_count() == got.height


def test_code_metadata(built):
    out, _ = built
    codes = {code: row for code, row in read_codes(out).items() if code.startswith("MEASUREMENT//")}
    unit = {code: row["unit"] for code, row in codes.items()}
    assert unit["MEASUREMENT//Vital Signs//Temp//UNK"] == "[degF]"
    assert unit["MEASUREMENT//Vital Signs//BP//SYSTOLIC//UNK"] == "mm[Hg]"
    assert unit["MEASUREMENT//Vital Signs//SpO2//%"] == "%"
    assert unit["MEASUREMENT//Vital Signs//O2 Device//Nasal cannula"] is None
    assert all(row["description"] for row in codes.values())
    assert not [code for code in codes if "COMPLICATION" in code or "Disposition" in code]


def test_every_other_event_is_the_default_specs(built, default_events: pl.DataFrame):
    _, events = built
    key = ["subject_id", "time", "code", "numeric_value", "text_value"]
    other = events.filter(~MEASUREMENT).select(key).sort(key, nulls_last=True)
    assert other.equals(default_events.select(key).sort(key, nulls_last=True))
