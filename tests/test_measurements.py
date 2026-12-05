"""The flowsheet measurements of the default spec, end to end, on the synthetic release of `conftest.py`.

The default spec runs the `mover_flowsheets` pre-stage and converts its `flowsheets` table. This runs a copy
of it with thresholds that suit a handful of made-up patients (the stage options are part of the spec), over
the synthetic EMR tables and the synthetic flowsheet archive that `raw_dir` puts next to the EPIC_EMR folder,
where the pre-stage finds it without being told, without the suMEDS enrichment. It checks the measurement
events and their code metadata, that every other event is exactly what `MOVER_EMR_only` builds from the same
EMR tables, and that the registered default spec stops with a clear error where it finds no archive.
"""

import shutil
from datetime import datetime
from pathlib import Path

import polars as pl
import pytest
import yaml
from MEDS_extract.config import MessyConfig
from sumeds.testing import read_codes, run_cli

from MOVER_MEDS import flowsheets as fs

SPEC = "MOVER"
SPEC_FP = Path(__file__).parents[1] / "src" / "MOVER_MEDS" / "event_configs.yaml"
STAGE_OPTIONS = (
    "    - mover_flowsheets:\n        min_surgeries: 2\n        min_value_patients: 2\n        n_buckets: 3\n"
)
MEASUREMENT = pl.col("code").str.starts_with("MEASUREMENT//")


def spec_for_few_patients(spec_fp: Path, out_fp: Path) -> Path:
    """A copy of the spec file `spec_fp` at `out_fp`, with flowsheet thresholds for a handful of patients."""
    spec = spec_fp.read_text()
    assert spec.count("    - mover_flowsheets\n") == 1
    out_fp.write_text(spec.replace("    - mover_flowsheets\n", STAGE_OPTIONS))
    return out_fp


def _run(spec: str, raw_dir: Path, output_dir: Path, ok: bool = True):
    result = run_cli(
        "meds-extract-run",
        f"spec={spec}",
        f"output_dir={output_dir}",
        "do_download=false",
        f"input_dir={raw_dir}",
        "skip_stages=[sumeds_enrich]",
        env={"MOVER_FLOWSHEETS": ""},
        ok=ok,
    )
    if not ok:
        return result
    shards = sorted((output_dir / "data").rglob("*.parquet"))
    return pl.concat([pl.read_parquet(fp) for fp in shards], how="diagonal_relaxed")


@pytest.fixture(scope="module")
def built(tmp_path_factory, raw_dir: Path) -> tuple[Path, pl.DataFrame]:
    root = tmp_path_factory.mktemp("default")
    spec_fp = spec_for_few_patients(SPEC_FP, root / "spec.yaml")
    out = root / "MEDS_cohort"
    return out, _run(str(spec_fp), raw_dir, out)


@pytest.fixture(scope="module")
def emr_only_events(tmp_path_factory, raw_dir: Path) -> pl.DataFrame:
    return _run("MOVER_EMR_only", raw_dir, tmp_path_factory.mktemp("emr_only") / "MEDS_cohort")


def test_the_spec_reads_the_flowsheets():
    config = MessyConfig.load(SPEC)
    assert config.dataset_name == SPEC
    assert "flowsheets" in config.table_prefixes
    raw = yaml.safe_load(SPEC_FP.read_text())
    assert [s if isinstance(s, str) else next(iter(s)) for s in raw["etl"]["pre_stages"]][-1] == fs.STAGE_NAME
    # The pre-stage writes exactly the columns the spec reads, so convert_to_parquet links its shards.
    assert set(config.needed_source_columns()["flowsheets"]) == set(fs.OUTPUT_SCHEMA.names)
    # The download source fetches the flowsheet archive after the EMR archive, and keeps it packed.
    (emr, flowsheets) = raw["sources"]["dataset"][0]["urls"]
    assert emr["url"].endswith("/EPIC_EMR.tar.gz")
    assert flowsheets["url"].endswith(f"/{fs.ARCHIVE_NAME}") and set(flowsheets) == {"url", "sha256"}


def test_without_the_archive_the_default_spec_stops_and_names_the_way_out(raw_dir: Path, tmp_path: Path):
    """No silent build without the measurements: the run fails, naming the paths and MOVER_EMR_only."""
    release = tmp_path / "release" / "EPIC_EMR" / "EMR"
    shutil.copytree(raw_dir, release)
    result = _run(SPEC, release, tmp_path / "MEDS_cohort", ok=False)
    output = result.stdout + result.stderr
    assert fs.ARCHIVE_NAME in output and "spec=MOVER_EMR_only" in output
    assert str(tmp_path / "release" / fs.ARCHIVE_NAME) in output
    assert not (tmp_path / "MEDS_cohort" / "data").exists()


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


def test_every_other_event_is_the_emr_only_specs(built, emr_only_events: pl.DataFrame):
    _, events = built
    key = ["subject_id", "time", "code", "numeric_value", "text_value", "operation_id"]
    other = events.filter(~MEASUREMENT).select(key).sort(key, nulls_last=True)
    assert other.equals(emr_only_events.select(key).sort(key, nulls_last=True))
    assert emr_only_events.filter(MEASUREMENT).is_empty()
